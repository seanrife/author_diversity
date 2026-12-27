"""Report missing author name data and empty bylines by distinct DOI.

Run with poetry run python src/report_author_name_coverage.py. Use all
distinct nonblank normalized DOIs in the citation file as the denominator.
If a DOI has several rows, any affected row counts toward the relevant total.
Only the DOI and byline classification are staged on disk.
"""

import argparse
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

if __package__:
    from .lib import doi, duckdb_batches
else:
    from lib import doi, duckdb_batches


PARTITIONS = 128
# Match the initials rule used for the DOI enrichment list. Two uppercase
# letters are treated as possible initials, including complete names like LI.
CASED_LETTER = r"[\p{Lu}\p{Ll}\p{Lt}]\p{M}*"
INITIAL_SEPARATOR = r"[.\s\p{Z}\-‐‑–]+"
TRAILING_PERIODS = r"(?:[\s\p{Z}]*\.)*"
INITIALS = (
    rf"(?:{CASED_LETTER}(?:{INITIAL_SEPARATOR}{CASED_LETTER})*"
    rf"|(?:\p{{Lu}}\p{{M}}*){{2}}){TRAILING_PERIODS}"
)


def stage_statuses(db, source, scratch, batch_rows):
    """Classify each citation row and stage its normalized DOI and status."""
    doi.register_doi_macros(db, PARTITIONS)
    db.execute("SET VARIABLE initials_pattern = ?", [INITIALS])
    db.execute(r"""
        CREATE TEMP MACRO nonblank(value) AS nullif(regexp_replace(
            value, '^[\s\p{Z}]+|[\s\p{Z}]+$', '', 'g'
        ), '');
        CREATE TEMP MACRO name_text(value) AS CASE
            WHEN json_type(value) = 'VARCHAR' THEN nonblank(json_extract_string(value, '$'))
        END;
        CREATE TEMP MACRO incomplete_name(author) AS (
            coalesce(name_text(author.given), name_text(author.first)) IS NULL
            OR regexp_full_match(coalesce(name_text(author.given), name_text(author.first)),
                                 getvariable('initials_pattern'))
            OR coalesce(name_text(author.family), name_text(author.surname),
                        name_text(author.last)) IS NULL
        );
    """)
    scanned = staged = 0
    expected = source.metadata.num_rows
    for batch in source.iter_batches(columns=["doi", "authors"], batch_size=batch_rows):
        duckdb_batches.check_disk_space(scratch.parent)
        db.register("citations_batch", batch)
        try:
            written, = db.execute("""
                COPY (
                    WITH parsed AS (
                        SELECT normalize_doi(doi) AS doi_key, nonblank(authors) AS raw,
                               try_cast(authors AS JSON) AS byline
                        FROM citations_batch
                        WHERE normalize_doi(doi) IS NOT NULL
                    ), names AS (
                        SELECT doi_key, raw, json_type(byline) AS byline_type,
                               json_transform(byline,
                                   '[{"given":"JSON","first":"JSON","family":"JSON",
                                      "surname":"JSON","last":"JSON"}]') AS authors
                        FROM parsed
                    )
                    SELECT doi_key, doi_bucket(doi_key) AS bucket,
                           CASE
                               WHEN raw IS NULL OR byline_type = 'NULL' OR len(authors) = 0
                                   THEN 'empty'
                               WHEN byline_type IS DISTINCT FROM 'ARRAY' THEN 'unreadable'
                               WHEN len(list_filter(authors, lambda author:
                                   incomplete_name(author))) > 0 THEN 'incomplete'
                               ELSE 'complete'
                           END AS status
                    FROM names
                ) TO $path (FORMAT PARQUET, COMPRESSION ZSTD, PARTITION_BY (bucket), APPEND)
            """, {"path": str(scratch)}).fetchall()[0]
        finally:
            db.unregister("citations_batch")
        staged += written
        scanned += batch.num_rows
        print(f"Scanned {scanned:,} of {expected:,} citation rows.", flush=True)
    if scanned != expected or staged > scanned:
        raise ValueError("Scanned or staged row count does not reconcile with the citation file")
    return scanned - staged


def count_dois(db, scratch):
    """Count each DOI once per measure, even if its rows span multiple batches."""
    totals = Counter()
    for bucket in sorted(scratch.glob("bucket=*")):
        paths = sorted(bucket.glob("*.parquet"))
        result = db.execute("""
            WITH doi_status AS (
                SELECT doi_key, bool_or(status <> 'complete') AS missing_or_incomplete,
                       bool_or(status = 'empty') AS empty,
                       bool_or(status = 'incomplete') AS incomplete,
                       bool_or(status = 'unreadable') AS unreadable
                FROM read_parquet(?, hive_partitioning = false)
                GROUP BY doi_key
            )
            SELECT count(*) AS total, countif(missing_or_incomplete) AS missing_or_incomplete,
                   countif(empty) AS empty, countif(incomplete) AS incomplete,
                   countif(unreadable) AS unreadable
            FROM doi_status
        """, [[str(path) for path in paths]])
        totals.update(dict(zip((column[0] for column in result.description), result.fetchall()[0])))
        for path in paths:
            path.unlink()
    return totals


def report_coverage(input_path, *, batch_rows=1_000_000, scratch_dir=None):
    """Print counts and percentages and return the counts for verification."""
    if batch_rows < 1:
        raise ValueError("Batch size must be positive")
    with (
        pq.ParquetFile(input_path) as source,
        TemporaryDirectory(dir=scratch_dir) as directory,
        duckdb.connect() as db,
    ):
        schema = source.schema_arrow
        for column in ("doi", "authors"):
            if column not in schema.names or schema.field(column).type not in (
                pa.string(), pa.large_string()
            ):
                raise ValueError(f"Expected a string {column} column in {input_path}")
        scratch = Path(directory)
        duckdb_batches.configure_connection(db, scratch, memory_limit="4GB", threads=4)
        print(f"Reading {input_path}.", flush=True)
        without_doi = stage_statuses(db, source, scratch / "statuses", batch_rows)
        print("Counting distinct normalized DOIs.", flush=True)
        counts = count_dois(db, scratch / "statuses")
        if counts["total"] > source.metadata.num_rows - without_doi:
            raise ValueError("Distinct DOI count exceeds the number of rows with a DOI")

    total = counts["total"]
    print(f"Distinct nonblank DOIs in {input_path}: {total:,}")
    print(f"Citation rows excluded because the DOI was blank: {without_doi:,}")
    for label, key in (
        ("Missing or incomplete author name data", "missing_or_incomplete"),
        ("Empty authors field", "empty"),
        ("At least one author with a missing or initials-only given name or missing surname", "incomplete"),
        ("Unreadable authors field", "unreadable"),
    ):
        count = counts[key]
        percentage = f"{count / total:.2%}" if total else "n/a"
        print(f"{label}: {percentage} ({count:,} of {total:,} DOIs)")
    return counts


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=Path("inputs/citations.parquet"))
    parser.add_argument("--batch-rows", type=int, default=1_000_000)
    parser.add_argument("--scratch-dir", type=Path, help="Directory for temporary partitions and DuckDB spill")
    args = parser.parse_args()
    report_coverage(args.input, batch_rows=args.batch_rows, scratch_dir=args.scratch_dir)


if __name__ == "__main__":
    main()
