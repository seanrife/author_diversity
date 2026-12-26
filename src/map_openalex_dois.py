"""Map study DOIs to OpenAlex Works IDs using bounded batches.

Run from the repository root with poetry run python src/map_openalex_dois.py.
DuckDB's httpfs extension must be available for the public S3 reads.

Both sources are partitioned by the same normalized DOI. Each OpenAlex
file is read in one batch, and each partition is joined independently.
This uses scratch space for the DOI and ID columns and bounds the size of
each join without rescanning the remote snapshot for every partition.
"""

import argparse
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic
from urllib.request import urlopen

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq


# The public manifest URL can move to a new release. Check its date first.
SNAPSHOT_DATE = "2026-10-14"
WORKS_PREFIX = "s3://openalex/data/parquet/works/"
MANIFEST_URL = "https://openalex.s3.amazonaws.com/data/parquet/works/manifest.json"
OUTPUT_SCHEMA = pa.schema([
    ("doi", pa.string()),
    ("openalex_id", pa.string()),
    ("candidate_openalex_ids", pa.list_(pa.string())),
])


def snapshot_files():
    """Read and validate the publisher's list of public Works Parquet files."""
    started = monotonic()
    print(f"Fetching the OpenAlex {SNAPSHOT_DATE} Works manifest.", flush=True)
    with urlopen(MANIFEST_URL, timeout=60) as response:
        manifest = json.load(response)
    if (manifest["date"], manifest["entity"], manifest["format"]) != (
        SNAPSHOT_DATE, "works", "parquet"
    ):
        raise ValueError(f"Expected public OpenAlex Works Parquet release {SNAPSHOT_DATE}")
    files = [record["url"] for record in manifest["files"]]
    if not files or len(set(files)) != len(files):
        raise ValueError("Manifest has no Works files or contains duplicate paths")
    if not all(path.startswith(WORKS_PREFIX) and path.endswith(".parquet") for path in files):
        raise ValueError("Manifest contains an unexpected Works file path")
    print(f"Found {len(files):,} Works files in {monotonic() - started:.1f}s.", flush=True)
    return files


def partition_study(db, doi_path, destination, study_batch_rows):
    """Scan the study DOI column once and report each batch written to disk."""
    started = monotonic()
    print(f"Reading and partitioning study DOIs from {doi_path}.", flush=True)
    staged_rows = 0
    with pq.ParquetFile(doi_path) as study:
        schema = study.schema_arrow
        doi_type = schema.field("doi").type if "doi" in schema.names else None
        if doi_type not in (pa.string(), pa.large_string()):
            raise ValueError("Expected a VARCHAR doi column in the study Parquet")
        input_rows = study.metadata.num_rows
        print(f"Staging {input_rows:,} study DOI rows in batches of up to "
              f"{study_batch_rows:,}.", flush=True)
        for batch in study.iter_batches(batch_size=study_batch_rows, columns=["doi"]):
            db.register("study_batch", batch)
            try:
                written, = db.execute("""
                    COPY (
                        SELECT doi, normalize_doi(doi) AS doi_key, doi_bucket(doi_key) AS bucket
                        FROM study_batch
                    ) TO $path (FORMAT PARQUET, COMPRESSION ZSTD, PARTITION_BY (bucket), APPEND)
                """, {"path": str(destination)}).fetchall()[0]
            finally:
                db.unregister("study_batch")
            if written != batch.num_rows:
                raise ValueError("Staged study batch row count differs from input batch")
            staged_rows += written
            print(f"Staged {staged_rows:,} of {input_rows:,} study DOI rows "
                  f"({staged_rows / input_rows:.1%}) in {monotonic() - started:.1f}s.", flush=True)
    if staged_rows != input_rows:
        raise ValueError("Staged study row count differs from input")
    return input_rows


def partition_works(db, works_files, destination, file_batch_size):
    """Stage OpenAlex work keys and IDs in batches of source files."""
    # Only read the two columns used in the mapping. Null work DOIs and IDs
    # cannot produce a usable match. APPEND keeps earlier batches in place.
    for start in range(0, len(works_files), file_batch_size):
        batch = works_files[start:start + file_batch_size]
        end = start + len(batch)
        batch_started = monotonic()
        print(f"Reading Works files {start + 1:,}–{end:,} of {len(works_files):,}.", flush=True)
        work_rows, = db.execute("""
            COPY (
                SELECT normalize_doi(doi) AS doi_key, id AS openalex_id,
                       doi_bucket(doi_key) AS bucket
                FROM read_parquet($files, hive_partitioning = false)
                WHERE doi_key IS NOT NULL AND id IS NOT NULL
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
            SEMI JOIN study_partition s ON w.doi_key = s.doi_key
            GROUP BY w.doi_key
        )
        SELECT s.doi,
               CASE WHEN len(m.ids) = 1 THEN m.ids[1] END AS openalex_id,
               CASE WHEN len(m.ids) > 1 THEN m.ids END AS candidate_openalex_ids
        FROM study_partition s
        LEFT JOIN matches m ON s.doi_key = m.doi_key
    """).to_arrow_reader(65_536)


def map_dois(doi_path, output, works_files, *, file_batch_size=16, study_batch_rows=2_000_000,
             partitions=128, memory_limit="4GB", threads=2, scratch_dir=None):
    """Build a compressed mapping and publish it after checking rows and schema."""
    if output.exists():
        raise FileExistsError(f"Choose a new output path. {output} already exists")
    if min(file_batch_size, study_batch_rows, partitions, threads) < 1:
        raise ValueError("Batch size, partition count and threads must be positive")
    started = monotonic()
    output.parent.mkdir(parents=True, exist_ok=True)
    schema = OUTPUT_SCHEMA.with_metadata({
        "openalex_snapshot_date": SNAPSHOT_DATE,
        "openalex_manifest": MANIFEST_URL,
        "duckdb_version": duckdb.__version__,
    })
    # Keep the partial output beside its destination and the scratch files in
    # the requested scratch directory. Both are cleaned up on an exception.
    with (TemporaryDirectory(dir=output.parent) as publish_dir,
          TemporaryDirectory(dir=scratch_dir or output.parent) as scratch_path,
          duckdb.connect() as db):
        staging = Path(publish_dir) / "mapping.parquet"
        scratch = Path(scratch_path)
        print(f"Mapping DOIs to {output} with {partitions:,} partitions, "
              f"{threads:,} DuckDB threads, and a {memory_limit} buffer limit. "
              f"Scratch directory is {scratch}.", flush=True)
        db.execute("SET memory_limit = ?", [memory_limit])
        db.execute("SET threads = ?", [threads])
        db.execute("SET temp_directory = ?", [str(scratch / "spill")])
        db.execute("SET preserve_insertion_order = false")
        db.execute("SET enable_external_file_cache = false")
        db.execute("SET partitioned_write_max_open_files = 32")
        db.execute("SET partitioned_write_flush_threshold = 32768")
        db.execute("SET VARIABLE partition_count = ?", [partitions])
        db.execute(r"""
            CREATE TEMP MACRO normalize_doi(value) AS nullif(
                trim(regexp_replace(lower(trim(value)), '^(https?://(dx\.)?doi\.org/|doi:)', '')),
                ''
            );
            CREATE TEMP MACRO doi_bucket(key) AS
                hash(key) % getvariable('partition_count');
        """)
        input_rows = partition_study(db, doi_path, scratch / "study", study_batch_rows)
        if input_rows:
            partition_works(db, works_files, scratch / "works", file_batch_size)
        unique = ambiguous = joined_rows = 0
        print("Joining DOI partitions and writing Parquet.", flush=True)
        with pq.ParquetWriter(staging, schema, compression="zstd") as writer:
            for bucket in range(partitions):
                bucket_name = f"bucket={bucket}"
                study = sorted(str(path) for path in
                               (scratch / "study" / bucket_name).glob("*.parquet"))
                if not study:
                    continue
                works = sorted(str(path) for path in
                               (scratch / "works" / bucket_name).glob("*.parquet"))
                partition_started = monotonic()
                print(f"Joining DOI partition {bucket + 1:,} of {partitions:,}.", flush=True)
                with map_partition(db, study, works) as reader:
                    for batch in reader:
                        joined_rows += len(batch)
                        unique += len(batch) - batch.column("openalex_id").null_count
                        ambiguous += len(batch) - batch.column("candidate_openalex_ids").null_count
                        writer.write_batch(batch)
                print(f"Joined partition {bucket + 1:,} in "
                      f"{monotonic() - partition_started:.1f}s. "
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
    parser.add_argument("--memory-limit", default="4GB", help="DuckDB buffer limit (default 4GB)")
    parser.add_argument("--threads", type=int, default=2, help="DuckDB threads (default 2)")
    parser.add_argument("--scratch-dir", type=Path,
                        help="Existing directory for temporary Parquet files and DuckDB spill")
    args = parser.parse_args()
    map_dois(args.dois, args.output, snapshot_files(), file_batch_size=args.file_batch_size,
             study_batch_rows=args.study_batch_rows,
             partitions=args.partitions, memory_limit=args.memory_limit, threads=args.threads,
             scratch_dir=args.scratch_dir)


if __name__ == "__main__":
    main()
