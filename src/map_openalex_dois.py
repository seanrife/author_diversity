"""Map study DOIs to OpenAlex Works IDs using bounded batches.

Run from the repository root with poetry run python src/map_openalex_dois.py.
DuckDB's httpfs extension must be available for the public S3 reads.

Each pass stages a group of partitions defined by the normalized DOI,
scans the OpenAlex DOI and ID columns, and writes that group's results.
The scratch files are removed before the next pass. Smaller groups use
less scratch space and require more scans of the remote files.
"""

import argparse
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

if __package__:
    from .lib import doi, duckdb_batches, openalex
else:
    from lib import doi, duckdb_batches, openalex

# The public manifest URL can move to a new release. Check its date first.
SNAPSHOT_DATE = "2026-10-14"
OUTPUT_SCHEMA = pa.schema([
    ("doi", pa.string()),
    ("openalex_id", pa.string()),
    ("candidate_openalex_ids", pa.list_(pa.string())),
])


def partition_works(db, works_files, destination, file_batch_size, disk_paths):
    """Keep only Works matches to keys staged for this pass."""
    for start in range(0, len(works_files), file_batch_size):
        duckdb_batches.check_disk_space(*disk_paths)
        batch = works_files[start:start + file_batch_size]
        end = start + len(batch)
        batch_started = monotonic()
        print(f"Reading Works files {start + 1:,}–{end:,} of {len(works_files):,}.", flush=True)
        work_rows, = db.execute("""
            COPY (
                SELECT w.doi_key, w.openalex_id, w.bucket
                FROM (
                    SELECT normalize_doi(doi) AS doi_key, id AS openalex_id,
                           doi_bucket(doi_key) AS bucket
                    FROM read_parquet($files, hive_partitioning = false)
                    WHERE doi_key IS NOT NULL AND id IS NOT NULL AND in_pass(bucket)
                ) w
                SEMI JOIN study_keys s ON w.doi_key = s.doi_key
            ) TO $path (FORMAT PARQUET, COMPRESSION ZSTD, PARTITION_BY (bucket), APPEND)
        """, {"files": batch, "path": str(destination)}).fetchall()[0]
        print(f"Staged {work_rows:,} DOI and ID pairs in {monotonic() - batch_started:.1f}s. "
              f"{end:,} of {len(works_files):,} Works files complete.", flush=True)


def map_partition(db, study_files, works_files):
    """Return an Arrow reader with one row per input DOI in this partition."""
    db.read_parquet(study_files, hive_partitioning=False).create_view("study_partition")
    if works_files:
        db.read_parquet(works_files, hive_partitioning=False).create_view("works_partition")
    else:
        db.sql("""
            SELECT NULL::VARCHAR AS doi_key, NULL::VARCHAR AS openalex_id WHERE false
        """).create_view("works_partition")

    # Deduplicate identical work matches across all batches before deciding
    # whether a DOI is ambiguous. Keep the original DOI strings in the output.
    return db.sql("""
        WITH matches AS (
            SELECT w.doi_key, list(DISTINCT w.openalex_id ORDER BY w.openalex_id) AS ids
            FROM works_partition w
            GROUP BY w.doi_key
        )
        SELECT s.doi,
               CASE WHEN len(m.ids) = 1 THEN m.ids[1] END AS openalex_id,
               CASE WHEN len(m.ids) > 1 THEN m.ids END AS candidate_openalex_ids
        FROM study_partition s
        LEFT JOIN matches m ON s.doi_key = m.doi_key
    """).to_arrow_reader(65_536)


def map_dois(doi_path, output, works_files, *, file_batch_size=16, study_batch_rows=2_000_000,
             partitions=128, partitions_per_pass=16, memory_limit="4GB", threads=2,
             scratch_dir=None):
    """Build a compressed mapping and publish it after checking rows and schema."""
    if output.exists():
        raise FileExistsError(f"Choose a new output path. {output} already exists")
    if min(file_batch_size, study_batch_rows, partitions, partitions_per_pass, threads) < 1:
        raise ValueError("Batch size, partition counts and threads must be positive")
    started = monotonic()
    output.parent.mkdir(parents=True, exist_ok=True)
    scratch_parent = scratch_dir or output.parent
    disk_paths = tuple(dict.fromkeys((output.parent, scratch_parent)))
    duckdb_batches.check_disk_space(*disk_paths)
    schema = OUTPUT_SCHEMA.with_metadata({
        "openalex_snapshot_date": SNAPSHOT_DATE,
        "openalex_manifest": openalex.MANIFEST_URL,
        "duckdb_version": duckdb.__version__,
    })
    # Keep one open output writer across passes so finalizing the file needs
    # no second copy. Each pass owns a temporary directory and DuckDB session.
    with (TemporaryDirectory(dir=output.parent) as publish_dir,
          pq.ParquetFile(doi_path) as study):
        staging = Path(publish_dir) / "mapping.parquet"
        doi_type = study.schema_arrow.field("doi").type if "doi" in study.schema_arrow.names else None
        if doi_type not in (pa.string(), pa.large_string()):
            raise ValueError("Expected a VARCHAR doi column in the study Parquet")
        input_rows = study.metadata.num_rows
        print(f"Mapping DOIs to {output} with {partitions:,} partitions, "
              f"up to {partitions_per_pass:,} per pass, {threads:,} DuckDB threads, "
              f"and a {memory_limit} buffer limit. Scratch location is {scratch_parent}.",
              flush=True)
        unique = ambiguous = joined_rows = 0
        with pq.ParquetWriter(staging, schema, compression="zstd") as writer:
            for first in range(0, partitions if input_rows else 0, partitions_per_pass):
                end = min(first + partitions_per_pass, partitions)
                print(f"Starting pass for DOI partitions {first + 1:,}–{end:,} "
                      f"of {partitions:,}.", flush=True)
                with TemporaryDirectory(dir=scratch_parent) as scratch_path, duckdb.connect() as db:
                    scratch = Path(scratch_path)
                    duckdb_batches.configure_pass(db, scratch, first, end, memory_limit, threads)
                    doi.register_doi_macros(db, partitions)
                    staged_rows = doi.partition_study(
                        db, study, scratch / "study", study_batch_rows, disk_paths
                    )
                    if not staged_rows:
                        continue
                    duckdb_batches.check_disk_space(*disk_paths)
                    doi.create_study_keys(db, scratch / "study")
                    partition_works(db, works_files, scratch / "works", file_batch_size, disk_paths)
                    db.execute("DROP TABLE study_keys")
                    pass_start_rows = joined_rows
                    for bucket in range(first, end):
                        bucket_name = f"bucket={bucket}"
                        study_files = sorted(str(path) for path in
                                             (scratch / "study" / bucket_name).glob("*.parquet"))
                        if not study_files:
                            continue
                        matching_files = sorted(str(path) for path in
                                                (scratch / "works" / bucket_name).glob("*.parquet"))
                        print(f"Joining DOI partition {bucket + 1:,} of {partitions:,}.", flush=True)
                        duckdb_batches.check_disk_space(*disk_paths)
                        with map_partition(db, study_files, matching_files) as reader:
                            for batch in reader:
                                duckdb_batches.check_disk_space(*disk_paths)
                                writer.write_batch(batch)
                                joined_rows += len(batch)
                                unique += len(batch) - batch.column("openalex_id").null_count
                                ambiguous += len(batch) - batch.column("candidate_openalex_ids").null_count
                    if joined_rows - pass_start_rows != staged_rows:
                        raise ValueError("Joined row count differs from study rows staged for this pass")
                duckdb_batches.check_disk_space(*disk_paths)
                print(f"Finished pass and removed its scratch files. "
                      f"{joined_rows:,} of {input_rows:,} DOI rows written.", flush=True)
        print("Validating Parquet row count and schema.", flush=True)
        with pq.ParquetFile(staging) as written:
            if written.metadata.num_rows != input_rows:
                raise ValueError("Output row count differs from input")
            if not written.schema_arrow.equals(schema):
                raise ValueError("Unexpected output Parquet column types")
        # Linking publishes the completed file and fails if another run
        # created the destination in the meantime.
        output.hardlink_to(staging)
    print(f"{input_rows:,} rows written to {output}. {unique:,} unique, "
          f"{ambiguous:,} ambiguous, {input_rows - unique - ambiguous:,} unmatched. "
          f"Mapping took {monotonic() - started:.1f}s.", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dois", type=Path, default=Path("outputs/doi_list.parquet"))
    parser.add_argument("--output", type=Path, default=Path("outputs/doi_openalex_ids.parquet"))
    parser.add_argument("--file-batch-size", type=int, default=16,
                        help="OpenAlex files per scan batch (default 16)")
    parser.add_argument("--study-batch-rows", type=int, default=2_000_000,
                        help="Study DOI rows per staging batch (default 2,000,000)")
    parser.add_argument("--partitions", type=int, default=128,
                        help="DOI partitions joined individually (default 128)")
    parser.add_argument("--partitions-per-pass", type=int, default=16,
                        help="Partitions staged at once (default 16). Lower for less scratch space.")
    parser.add_argument("--memory-limit", default="4GB", help="DuckDB buffer limit (default 4GB)")
    parser.add_argument("--threads", type=int, default=2, help="DuckDB threads (default 2)")
    parser.add_argument("--scratch-dir", type=Path,
                        help="Existing directory for temporary Parquet files and DuckDB spill")
    args = parser.parse_args()
    map_dois(args.dois, args.output, openalex.snapshot_files(SNAPSHOT_DATE),
             file_batch_size=args.file_batch_size,
             study_batch_rows=args.study_batch_rows,
             partitions_per_pass=args.partitions_per_pass,
             partitions=args.partitions, memory_limit=args.memory_limit, threads=args.threads,
             scratch_dir=args.scratch_dir)


if __name__ == "__main__":
    main()
