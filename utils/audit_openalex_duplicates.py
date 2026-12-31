"""Report suspected duplicate authors by team size on OpenAlex replacement bylines.

Run from the repository root with poetry run python -m utils.audit_openalex_duplicates.
The population is the retained OpenAlex replacement bylines in authors.parquet.
Team size is the retained position count after the author merge's ORCID deduplication.
The audit reports counts to stdout and progress to stderr.
"""

import argparse
from collections import defaultdict
import csv
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

import duckdb

from src.lib import doi, duckdb_batches


# Use narrower bands for typical teams and wider bands for the upper tail.
TEAM_BANDS = ("1", "2", "3–5", "6–10", "11–25", "26–50", "51–100", "101–250", "251+")
METRICS = (
    "papers", "positions", "matching_id_and_names_papers", "matching_id_and_names_excess",
    "eligible_excess", "same_name_papers", "same_name_excess",
)


def stage_positions(db, authors, openalex, scratch):
    """Keep only retained replacement positions and the OpenAlex evidence for them."""
    retained = scratch / "retained"
    evidence = scratch / "openalex"
    duckdb_batches.check_disk_space(scratch)
    [(staged,)] = db.execute("""
        COPY (
            SELECT doi, author_position, given, family,
                   name_complete IS TRUE AND classification_blocked IS FALSE AS eligible,
                   doi_bucket(doi) AS bucket
            FROM read_parquet($authors)
            WHERE match_rule = 'openalex_byline' AND in_pass(bucket)
        ) TO $retained (FORMAT PARQUET, COMPRESSION ZSTD, PARTITION_BY (bucket))
    """, {"authors": str(authors), "retained": str(retained)}).fetchall()
    if staged:
        duckdb_batches.check_disk_space(scratch)
        db.execute("""
            COPY (
                SELECT o.doi, o.author_position, o.openalex_author_id, o.raw_author_name,
                       doi_bucket(o.doi) AS bucket
                FROM read_parquet($openalex) o
                SEMI JOIN read_parquet($retained, hive_partitioning = false) a
                    USING (doi, author_position)
                WHERE in_pass(bucket)
            ) TO $evidence (FORMAT PARQUET, COMPRESSION ZSTD, PARTITION_BY (bucket))
        """, {
            "openalex": str(openalex),
            "retained": str(retained / "bucket=*" / "*.parquet"),
            "evidence": str(evidence),
        }).fetchall()
    return retained, evidence, staged


def summarize_bucket(db, retained_files, openalex_files, top):
    """Validate the position join and count repeated entries within each paper."""
    if not openalex_files:
        raise ValueError("No OpenAlex position records for a retained DOI partition")
    db.execute("""
        CREATE TEMP TABLE positions AS
        SELECT a.*, o.author_position IS NOT NULL AS matched,
               o.openalex_author_id, o.raw_author_name
        FROM read_parquet(?, hive_partitioning = false) a
        LEFT JOIN read_parquet(?, hive_partitioning = false) o USING (doi, author_position)
    """, [retained_files, openalex_files]).fetchall()

    invalid = db.execute("""
        SELECT doi
        FROM positions
        GROUP BY doi
        HAVING doi IS NULL OR trim(doi) = '' OR min(author_position) < 1
            OR count(*) <> count(DISTINCT author_position) OR NOT bool_and(matched)
        LIMIT 1
    """).fetchall()
    if invalid:
        raise ValueError(f"Missing or repeated author position in the join for DOI {invalid[0][0]!r}")

    # An excess count is the number of positions beyond one per matching
    # group. Compute eligible excess within eligible positions, since only
    # those can feed either demographic classifier. Name counts can overlap
    # with the ID-and-name counts and include possible namesakes.
    db.execute("""
        CREATE TEMP TABLE papers AS
        WITH sizes AS (
            SELECT doi, count(*) AS team_size FROM positions GROUP BY doi
        ), identical_entries AS (
            SELECT doi, count(*) - 1 AS excess,
                   greatest(countif(eligible) - 1, 0) AS eligible_excess
            FROM positions
            WHERE nullif(trim(openalex_author_id), '') IS NOT NULL
              AND nullif(trim(raw_author_name), '') IS NOT NULL
            GROUP BY doi, openalex_author_id, raw_author_name, given, family
            HAVING count(*) > 1
        ), repeated_entries AS (
            SELECT doi, sum(excess) AS excess, sum(eligible_excess) AS eligible_excess
            FROM identical_entries GROUP BY doi
        ), identical_names AS (
            SELECT doi, count(*) - 1 AS excess
            FROM positions
            WHERE nullif(trim(given), '') IS NOT NULL AND nullif(trim(family), '') IS NOT NULL
            GROUP BY doi, given, family HAVING count(*) > 1
        ), repeated_names AS (
            SELECT doi, sum(excess) AS excess FROM identical_names GROUP BY doi
        )
        SELECT doi, team_size, coalesce(e.excess, 0) AS repeated_entries,
               coalesce(e.eligible_excess, 0) AS eligible_excess,
               coalesce(n.excess, 0) AS repeated_names
        FROM sizes LEFT JOIN repeated_entries e USING (doi)
                   LEFT JOIN repeated_names n USING (doi)
    """).fetchall()
    bands = db.execute("""
        SELECT CASE
                    WHEN team_size = 1 THEN 1
                    WHEN team_size = 2 THEN 2
                    WHEN team_size <= 5 THEN 3
                    WHEN team_size <= 10 THEN 4
                    WHEN team_size <= 25 THEN 5
                    WHEN team_size <= 50 THEN 6
                    WHEN team_size <= 100 THEN 7
                    WHEN team_size <= 250 THEN 8
                    ELSE 9
               END AS band,
               count(*), sum(team_size), countif(repeated_entries > 0),
               sum(repeated_entries), sum(eligible_excess),
               countif(repeated_names > 0), sum(repeated_names)
        FROM papers GROUP BY band
    """).fetchall()
    examples = db.execute("""
        SELECT doi, team_size, repeated_entries, eligible_excess, repeated_names
        FROM papers WHERE repeated_entries > 0
        ORDER BY repeated_entries DESC, doi LIMIT ?
    """, [top]).fetchall()
    db.execute("DROP TABLE papers").fetchall()
    db.execute("DROP TABLE positions").fetchall()
    return bands, examples


def audit(authors, openalex, *, partitions, partitions_per_pass, memory_limit, threads, scratch_dir, top):
    """Scan disjoint DOI partitions and keep only the summary and largest examples."""
    totals = defaultdict(lambda: [0] * len(METRICS))
    examples = []
    for first in range(0, partitions, partitions_per_pass):
        end = min(first + partitions_per_pass, partitions)
        print(f"Auditing DOI partitions {first + 1}–{end} of {partitions}.", file=sys.stderr, flush=True)
        with TemporaryDirectory(dir=scratch_dir) as directory, duckdb.connect() as db:
            scratch = Path(directory)
            duckdb_batches.configure_pass(db, scratch, first, end, memory_limit, threads)
            doi.register_doi_macros(db, partitions)
            retained, evidence, staged = stage_positions(db, authors, openalex, scratch)
            counted = 0
            for bucket in sorted(retained.glob("bucket=*")):
                inputs = sorted(bucket.glob("*.parquet"))
                matches = sorted((evidence / bucket.name).glob("*.parquet"))
                duckdb_batches.check_disk_space(scratch)
                bands, bucket_examples = summarize_bucket(db, list(map(str, inputs)), list(map(str, matches)), top)
                for band, *counts in bands:
                    counted += counts[1]
                    totals[band] = [
                        previous + current
                        for previous, current in zip(totals[band], counts, strict=True)
                    ]
                examples.extend(bucket_examples)
                examples.sort(key=lambda row: (-row[2], row[0]))
                del examples[top:]
                for path in inputs + matches:
                    path.unlink()
            if counted != staged:
                raise ValueError("Audited position count differs from the staged author count")
    return totals, examples


def print_report(totals, examples):
    """Report within-band prevalence and each band's share of repeat positions."""
    report = csv.writer(sys.stdout, delimiter="\t", lineterminator="\n")
    all_counts = [sum(counts[i] for counts in totals.values()) for i in range(len(METRICS))]
    all_matching_excess, all_name_excess = all_counts[3], all_counts[6]
    report.writerow((
        "team_size", *METRICS, "matching_papers_pct", "share_of_matching_excess_pct",
        "same_name_papers_pct", "share_of_same_name_excess_pct",
    ))
    for band, label in enumerate((*TEAM_BANDS, "All"), start=1):
        counts = all_counts if label == "All" else totals[band]
        papers, _, matching, matching_excess, _, same_name, same_name_excess = counts
        report.writerow((
            label, *counts,
            f"{100 * matching / papers:.2f}" if papers else "",
            f"{100 * matching_excess / all_matching_excess:.2f}" if all_matching_excess else "",
            f"{100 * same_name / papers:.2f}" if papers else "",
            f"{100 * same_name_excess / all_name_excess:.2f}" if all_name_excess else "",
        ))
    if examples:
        report.writerow(())
        report.writerow(("doi", "team_size", "matching_id_and_names_excess", "eligible_excess", "same_name_excess"))
        report.writerows(examples)


def main():
    parser = argparse.ArgumentParser(
        description=__doc__.split("\n\n")[0],
        epilog=(
            "Matching entries share an OpenAlex ID, raw name and retained name components. "
            "Same-name counts use exact retained given and family names and can include namesakes. "
            "Eligible excess counts repeats among positions eligible for demographic classification."
        ),
    )
    parser.add_argument("--authors", type=Path, default=Path("outputs/authors.parquet"))
    parser.add_argument("--openalex", type=Path, default=Path("outputs/openalex_authors.parquet"))
    parser.add_argument("--partitions", type=int, default=128)
    parser.add_argument("--partitions-per-pass", type=int, default=32,
                        help="Use a smaller value to reduce scratch usage at the cost of more input scans")
    parser.add_argument("--threads", type=int, default=4)
    parser.add_argument("--memory-limit", default="4GB")
    parser.add_argument("--scratch-dir", type=Path, help="Existing directory for temporary files")
    parser.add_argument("--top", type=int, default=20, help="Show this many DOIs by excess positions")
    args = parser.parse_args()
    if min(args.partitions, args.partitions_per_pass, args.threads) < 1 or args.top < 0:
        parser.error("Partition counts and threads must be positive, and --top must be nonnegative")
    totals, examples = audit(**vars(args))
    print_report(totals, examples)


if __name__ == "__main__":
    main()
