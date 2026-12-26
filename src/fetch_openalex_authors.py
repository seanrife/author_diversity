"""Extract ordered author names and identifiers for study DOIs.

Run with poetry run python -m src.extract_openalex_authors.
Each pass scans the public Works snapshot in file batches and stages only
the requested fields for matching DOIs. The default runs eight passes to
limit peak scratch use. The finished Parquet also needs to fit on disk.
"""

import argparse
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

if __package__:
    from .lib import doi, duckdb_batches, openalex
else:
    from lib import doi, duckdb_batches, openalex

# Pin the release used by this workflow independently of the DOI mapper.
SNAPSHOT_DATE = "2026-10-14"
OUTPUT_SCHEMA = pa.schema([
    ("doi", pa.string()),
    ("author_position", pa.int64()),
    ("raw_author_name", pa.string()),
    ("author_display_name", pa.string()),
    ("openalex_author_id", pa.string()),
    ("raw_orcid", pa.string()),
    ("author_orcid", pa.string()),
    ("observed_orcids", pa.list_(pa.string())),
])


def stage_bylines(db, works_files, destination, file_batch_size, disk_paths):
    """Stage compact bylines only for the normalized DOI keys in this pass."""
    for start in range(0, len(works_files), file_batch_size):
        duckdb_batches.check_disk_space(*disk_paths)
        files = works_files[start:start + file_batch_size]
        end = start + len(files)
        print(f"Reading Works files {start + 1:,}–{end:,} of {len(works_files):,}.", flush=True)
        written, = db.execute("""
            COPY (
                SELECT w.doi_key, doi_bucket(w.doi_key) AS bucket,
                       list_transform(w.authorships, lambda a: struct_pack(
                           raw_author_name := a.raw_author_name,
                           author_display_name := a.author.display_name,
                           openalex_author_id := a.author.id,
                           raw_orcid := a.raw_orcid,
                           author_orcid := a.author.orcid,
                           observed_orcids := a.author.observed_orcids
                       )) AS authors
                FROM (
                    SELECT normalize_doi(doi) AS doi_key, authorships
                    FROM read_parquet($files, hive_partitioning = false)
                    WHERE doi IS NOT NULL AND in_pass(doi_bucket(doi_key))
                ) w
                SEMI JOIN study_keys s ON w.doi_key = s.doi_key
            ) TO $path (FORMAT PARQUET, COMPRESSION ZSTD, PARTITION_BY (bucket), APPEND)
        """, {"files": files, "path": str(destination)}).fetchall()[0]
        print(f"Staged {written:,} bylines. {end:,} Works files complete.", flush=True)


def write_partition(db, files, writer, disk_paths):
    """Write one row per author position and report match coverage for this bucket."""
    # Count Works matches over all file batches before expanding the array.
    # Multiple Works records for the same DOI can describe different bylines.
    # Skip those DOIs so that no position is attributed to an arbitrary work.
    db.execute("""
        CREATE TEMP TABLE work_matches AS
        SELECT doi_key, count(*) AS matches, first(authors) AS authors
        FROM read_parquet(?, hive_partitioning = false)
        GROUP BY doi_key
    """, [files])
    db.execute("""
        CREATE TEMP VIEW matched_bylines AS
        SELECT doi_key, authors FROM work_matches WHERE matches = 1
    """)
    matched, ambiguous, empty, expected = db.execute("""
        SELECT count(*), countif(matches > 1),
               countif(matches = 1 AND coalesce(len(authors), 0) = 0),
               coalesce(sum(len(authors)) FILTER (WHERE matches = 1), 0)
        FROM work_matches
    """).fetchall()[0]
    written = 0
    with db.sql("""
        SELECT doi_key AS doi, author_position, a.raw_author_name,
               a.author_display_name, a.openalex_author_id, a.raw_orcid,
               a.author_orcid, a.observed_orcids
        FROM (
            SELECT doi_key, unnest(authors) AS a,
                   generate_subscripts(authors, 1) AS author_position
            FROM matched_bylines
        )
    """).to_arrow_reader(65_536) as reader:
        for batch in reader:
            duckdb_batches.check_disk_space(*disk_paths)
            writer.write_batch(batch)
            written += batch.num_rows
    if written != expected:
        raise ValueError("Output row count differs from matched byline lengths")
    db.execute("DROP VIEW matched_bylines")
    db.execute("DROP TABLE work_matches")
    return {"matched": matched, "ambiguous": ambiguous, "empty": empty, "written": written}


def extract_authors(
    doi_path, output, works_files, *, partitions=128, partitions_per_pass=16,
    file_batch_size=16, study_batch_rows=2_000_000, memory_limit="4GB",
    threads=2, scratch_dir=None,
):
    """Stream long-format authorships into one validated output Parquet."""
    if min(partitions, partitions_per_pass, file_batch_size, study_batch_rows, threads) < 1:
        raise ValueError("Partition counts, batch sizes and threads must be positive")
    if output.exists():
        raise FileExistsError(f"Output already exists at {output}")
    output.parent.mkdir(parents=True, exist_ok=True)
    scratch_parent = scratch_dir or output.parent
    disk_paths = tuple(dict.fromkeys((output.parent, scratch_parent)))
    schema = OUTPUT_SCHEMA.with_metadata({
        "openalex_snapshot_date": SNAPSHOT_DATE,
        "openalex_manifest": openalex.MANIFEST_URL,
        "retrieved_at_utc": datetime.now(timezone.utc).isoformat(),
        "doi_input": str(doi_path),
        "work_files_scanned_per_pass": str(len(works_files)),
    })
    counts = Counter()
    with pq.ParquetFile(doi_path) as study, TemporaryDirectory(dir=output.parent) as staging:
        if "doi" not in study.schema_arrow.names or study.schema_arrow.field("doi").type not in (
            pa.string(), pa.large_string()
        ):
            raise ValueError("Expected a string doi column")
        partial = Path(staging) / "authors.parquet"
        with pq.ParquetWriter(partial, schema, compression="zstd") as writer:
            # Every pass uses the same Works file list and a disjoint range of
            # DOI buckets. Staging only that range limits peak scratch usage.
            for first in range(0, partitions if study.metadata.num_rows else 0, partitions_per_pass):
                end = min(first + partitions_per_pass, partitions)
                print(f"Processing DOI partitions {first + 1:,}–{end:,} of {partitions:,}.", flush=True)
                with TemporaryDirectory(dir=scratch_parent) as directory, duckdb.connect() as db:
                    scratch = Path(directory)
                    duckdb_batches.configure_pass(db, scratch, first, end, memory_limit, threads)
                    doi.register_doi_macros(db, partitions)
                    study_path = scratch / "study"
                    staged = doi.partition_study(db, study, study_path, study_batch_rows, disk_paths)
                    counts["input_rows"] += staged
                    if not staged:
                        continue
                    keys = doi.create_study_keys(db, study_path)
                    counts["doi_keys"] += keys
                    if not keys:
                        continue
                    # study_keys is now materialized. Release the input staging
                    # before writing the larger matched authorship arrays.
                    for path in study_path.glob("bucket=*/*.parquet"):
                        path.unlink()
                    bylines = scratch / "bylines"
                    stage_bylines(db, works_files, bylines, file_batch_size, disk_paths)
                    db.execute("DROP TABLE study_keys")
                    for bucket in sorted(bylines.glob("bucket=*")):
                        files = sorted(bucket.glob("*.parquet"))
                        duckdb_batches.check_disk_space(*disk_paths)
                        counts.update(write_partition(db, [str(path) for path in files], writer, disk_paths))
                        for path in files:
                            path.unlink()
                print(f"Wrote {counts['written']:,} author rows so far.", flush=True)
        if counts["input_rows"] != study.metadata.num_rows or counts["matched"] > counts["doi_keys"]:
            raise ValueError("DOI partition totals do not reconcile")
        with pq.ParquetFile(partial) as result:
            if result.metadata.num_rows != counts["written"] or not result.schema_arrow.equals(schema):
                raise ValueError("Unexpected output row count or Parquet schema")
        output.hardlink_to(partial)
    print(
        f"Wrote {counts['written']:,} author rows to {output}. "
        f"Of {counts['doi_keys']:,} distinct nonblank DOIs, "
        f"{counts['doi_keys'] - counts['matched']:,} were unmatched, "
        f"{counts['ambiguous']:,} had multiple Works matches and were skipped, "
        f"and {counts['empty']:,} matched a single work with no authorships. "
        f"Collapsed or excluded {counts['input_rows'] - counts['doi_keys']:,} duplicate or blank inputs.",
        flush=True,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dois", type=Path, default=Path("outputs/dois_needing_author_data.parquet"))
    parser.add_argument("--output", type=Path, default=Path("outputs/openalex_authors.parquet"))
    parser.add_argument("--partitions-per-pass", type=int, default=16,
                        help="DOI partitions staged per Works scan (default 16 out of 128)")
    parser.add_argument("--file-batch-size", type=int, default=16,
                        help="Works files read per batch within each scan (default 16)")
    parser.add_argument("--memory-limit", default="4GB")
    parser.add_argument("--threads", type=int, default=2)
    parser.add_argument("--scratch-dir", type=Path)
    args = parser.parse_args()
    extract_authors(
        args.dois, args.output, openalex.snapshot_files(SNAPSHOT_DATE),
        partitions_per_pass=args.partitions_per_pass, file_batch_size=args.file_batch_size,
        memory_limit=args.memory_limit, threads=args.threads, scratch_dir=args.scratch_dir,
    )


if __name__ == "__main__":
    main()
