"""Export finite-team adjusted Blau indices with one row per DOI.

For each DOI and dimension, count only authors classified on that
dimension. The index is the fraction of pairs of distinct classified
authors with different labels. It is equivalent to multiplying the
ordinary Blau index by n/(n-1). Return null when n is less than two.

Include a paper if any position has a valid label on either dimension.
Use author positions internally to check for duplicate labels. Both
input exports already use normalized DOIs.

Each pass stages a disjoint range of DOI partitions once. With multiple
workers, each resolves a separate partition and writes a temporary file.
The main process combines the files into a single Parquet export.
"""

import argparse
from collections import deque
from concurrent.futures import ProcessPoolExecutor
from multiprocessing import get_context
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

if __package__:
    from .lib import doi, duckdb_batches
else:
    from lib import doi, duckdb_batches


KEY_FIELDS = [("doi", pa.string()), ("author_position", pa.int64())]
OUTPUT_SCHEMA = pa.schema([
    ("doi", pa.string()),
    ("gender_blau", pa.float64()),
    ("ethnicity_blau", pa.float64()),
])


def input_rows(path, fields):
    """Read the input's schema and row count without scanning its data."""
    with pq.ParquetFile(path) as source:
        schema = source.schema_arrow
        for name, data_type in fields:
            if name not in schema.names or schema.field(name).type != data_type:
                raise ValueError(f"Expected a {data_type} column named {name} in {path}")
        return source.metadata.num_rows


def stage_labels(db, gender, ethnicity, destination):
    """Write only usable labels in this pass, assigning the whole DOI to one bucket."""
    [(count,)] = db.execute("""
        COPY (
            WITH classified AS (
                SELECT doi, author_position, gender_estimate AS gender_label,
                       NULL::VARCHAR AS ethnicity_label
                FROM read_parquet($gender)
                WHERE gender_estimate IN ('gf', 'gm')
                UNION ALL
                SELECT doi, author_position, NULL::VARCHAR AS gender_label, ethnicity_estimate
                FROM read_parquet($ethnicity)
                WHERE scored IS TRUE AND abstained IS FALSE
                    AND nullif(trim(ethnicity_estimate), '') IS NOT NULL
            ), checked AS (
                SELECT CASE WHEN nullif(trim(doi), '') IS NOT NULL THEN doi
                            ELSE error('Classified row is missing its DOI') END AS doi,
                       CASE WHEN author_position >= 1 THEN author_position
                            ELSE error('Classified row has an invalid author position') END AS author_position,
                       gender_label, ethnicity_label
                FROM classified
            )
            SELECT *, doi_bucket(doi) AS bucket
            FROM checked WHERE in_pass(doi_bucket(doi))
        ) TO $destination (FORMAT PARQUET, COMPRESSION ZSTD, PARTITION_BY (bucket))
    """, {"gender": str(gender), "ethnicity": str(ethnicity),
          "destination": str(destination)}).fetchall()
    return count


def write_bucket(db, files, writer, disk_paths):
    """Check labels by author key and write one row per DOI with both indices."""
    db.execute("""
        CREATE TEMP TABLE positions AS
        SELECT doi, author_position, max(gender_label) AS gender_label,
               max(ethnicity_label) AS ethnicity_label,
               count(gender_label) AS gender_rows, count(ethnicity_label) AS ethnicity_rows
        FROM read_parquet(?, hive_partitioning = false)
        GROUP BY doi, author_position
    """, [files])
    # Drain the single-row result before opening the Arrow stream on this
    # connection. DuckDB can leave the result active after fetchone().
    [(expected_dois, labels, duplicates)] = db.execute("""
        SELECT count(DISTINCT doi), coalesce(sum(gender_rows + ethnicity_rows), 0),
               countif(gender_rows > 1 OR ethnicity_rows > 1)
        FROM positions
    """).fetchall()
    if duplicates:
        raise ValueError(f"{duplicates:,} author keys have multiple valid labels in the same input")

    # For a category of size k there are k*(k-1) ordered pairs in the
    # same category. Subtract their total from all n*(n-1) ordered pairs.
    # Counting ordered pairs gives the same fraction as unordered pairs.
    written = 0
    with db.sql("""
        WITH classified AS (
            SELECT doi, 'gender' AS dimension, gender_label AS label
            FROM positions WHERE gender_label IS NOT NULL
            UNION ALL
            SELECT doi, 'ethnicity', ethnicity_label
            FROM positions WHERE ethnicity_label IS NOT NULL
        ), category_counts AS (
            SELECT doi, dimension, label, count(*) AS category_n
            FROM classified GROUP BY doi, dimension, label
        ), team_counts AS (
            SELECT doi, dimension, sum(category_n) AS n,
                   sum(category_n * (category_n - 1)) AS same_category_pairs
            FROM category_counts GROUP BY doi, dimension
        ), indices AS (
            SELECT doi, dimension,
                   CASE WHEN n >= 2 THEN
                       (n * (n - 1) - same_category_pairs)::DOUBLE / (n * (n - 1))
                   END AS blau
            FROM team_counts
        )
        SELECT doi, max(blau) FILTER (WHERE dimension = 'gender') AS gender_blau,
                    max(blau) FILTER (WHERE dimension = 'ethnicity') AS ethnicity_blau
        FROM indices GROUP BY doi
    """).to_arrow_reader(65_536) as reader:
        for batch in reader:
            duckdb_batches.check_disk_space(*disk_paths)
            writer.write_batch(batch)
            written += batch.num_rows
    if written != expected_dois:
        raise ValueError("The output DOI count differs from the classified DOI count")
    db.execute("DROP TABLE positions")
    return written, labels


def write_staged_bucket(db, bucket, writer, disk_paths):
    """Calculate a staged partition and release its label files."""
    files = sorted(bucket.glob("*.parquet"))
    rows, labels = write_bucket(db, list(map(str, files)), writer, disk_paths)
    for file in files:
        file.unlink()
    return rows, labels


def write_partition_file(bucket, part, schema, disk_paths, memory_limit, threads):
    """Calculate and write one partition with its own connection and spill directory."""
    with TemporaryDirectory(dir=part.parent) as directory, duckdb.connect() as db:
        duckdb_batches.configure_connection(db, Path(directory), memory_limit, threads)
        duckdb_batches.check_disk_space(*disk_paths)
        with pq.ParquetWriter(part, schema, compression="snappy") as writer:
            return write_staged_bucket(db, bucket, writer, disk_paths)


def write_parallel_pass(buckets, scratch, writer, schema, disk_paths, *,
                        workers, memory_limit, threads):
    """Combine parts in partition order with at most one queued part per worker."""
    written = processed_labels = 0
    pending = deque()

    def collect(part, future):
        nonlocal written, processed_labels
        rows, labels = future.result()
        with pq.ParquetFile(part) as source:
            if (source.metadata.num_rows != rows
                    or not source.schema_arrow.equals(schema, check_metadata=True)):
                raise ValueError(f"Unexpected diversity output schema or row count in {part.name}")
            for batch in source.iter_batches(batch_size=65_536, use_threads=False):
                duckdb_batches.check_disk_space(*disk_paths)
                writer.write_batch(batch)
        part.unlink()
        written += rows
        processed_labels += labels

    # Workers open their own DuckDB and Arrow state. Wait for them to close
    # their files before the pass directory is removed, even after an error.
    with ProcessPoolExecutor(max_workers=workers, mp_context=get_context("spawn")) as pool:
        for bucket in buckets:
            if len(pending) == workers:
                collect(*pending.popleft())
            part = scratch / f"{bucket.name}.parquet"
            future = pool.submit(write_partition_file, bucket, part, schema, disk_paths,
                                 memory_limit, threads)
            pending.append((part, future))
        while pending:
            collect(*pending.popleft())
    return written, processed_labels


def compute_diversity(gender, ethnicity, output, *, partitions=128, partitions_per_pass=32,
                      memory_limit="4GB", threads=4, scratch_dir=None, workers=1):
    """Process groups of DOI buckets and publish a validated Parquet file."""
    if min(partitions, partitions_per_pass, threads, workers) < 1:
        raise ValueError("Partition counts, threads, and workers must be positive")
    if output.exists():
        raise FileExistsError(f"Output already exists at {output}")
    gender_rows = input_rows(gender, [*KEY_FIELDS, ("gender_estimate", pa.string())])
    ethnicity_rows = input_rows(ethnicity, [
        *KEY_FIELDS, ("ethnicity_estimate", pa.string()),
        ("scored", pa.bool_()), ("abstained", pa.bool_()),
    ])
    schema = OUTPUT_SCHEMA.with_metadata({
        "gender_input": str(gender),
        "ethnicity_input": str(ethnicity),
        "gender_input_rows": str(gender_rows),
        "ethnicity_input_rows": str(ethnicity_rows),
        "row_grain": "One row per DOI with at least one valid author label",
        "gender_eligibility": "gender_estimate is gf or gm",
        "ethnicity_eligibility": "scored = true and abstained = false with a nonblank ethnicity_estimate",
        "adjustment": "Different-category pairs divided by all distinct pairs of classified authors",
        "minimum_classified_authors": "2 per DOI and dimension",
    })
    output.parent.mkdir(parents=True, exist_ok=True)
    scratch_parent = scratch_dir or output.parent
    scratch_parent.mkdir(parents=True, exist_ok=True)
    disk_paths = (output.parent, scratch_parent)
    duckdb_batches.check_disk_space(*disk_paths)
    written = 0
    with TemporaryDirectory(dir=output.parent) as publishing:
        partial = Path(publishing) / output.name
        with pq.ParquetWriter(partial, schema, compression="zstd") as writer:
            for first in range(0, partitions, partitions_per_pass):
                end = min(first + partitions_per_pass, partitions)
                print(f"Staging DOI partitions {first + 1}–{end} of {partitions}.", flush=True)
                with TemporaryDirectory(dir=scratch_parent) as directory:
                    scratch = Path(directory)
                    staging = scratch / "labels"
                    with duckdb.connect() as db:
                        duckdb_batches.configure_pass(db, scratch, first, end, memory_limit, threads)
                        doi.register_doi_macros(db, partitions)
                        duckdb_batches.check_disk_space(*disk_paths)
                        staged_labels = stage_labels(db, gender, ethnicity, staging)
                        buckets = sorted(staging.glob("bucket=*"))
                        active_workers = min(workers, len(buckets))
                        pass_rows = processed_labels = 0
                        if active_workers <= 1:
                            for bucket in buckets:
                                rows, labels = write_staged_bucket(db, bucket, writer, disk_paths)
                                pass_rows += rows
                                processed_labels += labels
                        else:
                            [(memory_bytes,)] = db.execute(
                                "SELECT try(parse_formatted_bytes(?))", [memory_limit]
                            ).fetchall()
                    if active_workers > 1:
                        # Release the staging connection before sharing its
                        # DuckDB memory and thread budgets among the workers.
                        worker_memory = memory_limit if memory_bytes is None else f"{memory_bytes // active_workers}B"
                        worker_threads = max(1, threads // active_workers)
                        print(f"Computing {len(buckets):,} partitions with {active_workers} workers.", flush=True)
                        pass_rows, processed_labels = write_parallel_pass(
                            buckets, scratch, writer, schema, disk_paths,
                            workers=active_workers, memory_limit=worker_memory, threads=worker_threads
                        )
                    if staged_labels != processed_labels:
                        raise ValueError("Staged label counts did not reconcile")
                    written += pass_rows
                print(f"Wrote {written:,} DOIs so far.", flush=True)
        with pq.ParquetFile(partial) as result:
            if (result.metadata.num_rows != written
                    or not result.schema_arrow.equals(schema, check_metadata=True)):
                raise ValueError("Unexpected diversity output schema or row count")
        output.hardlink_to(partial)
    print(f"Wrote {written:,} DOIs to {output}.", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--gender", type=Path, default=Path("outputs/author_gender.parquet"))
    parser.add_argument("--ethnicity", type=Path, default=Path("outputs/author_ethnicity.parquet"))
    parser.add_argument("--output", type=Path, default=Path("outputs/diversity.parquet"))
    parser.add_argument("--partitions", type=int, default=128)
    parser.add_argument("--partitions-per-pass", type=int, default=32,
                        help="Lower this to stage less data per scan")
    parser.add_argument("--workers", type=int, default=1,
                        help="DOI partitions processed concurrently (default 1)")
    parser.add_argument("--memory-limit", default="4GB",
                        help="DuckDB buffer limit for staging, divided among active workers")
    parser.add_argument("--threads", type=int, default=4,
                        help="DuckDB threads for staging, divided among active workers with at least one each")
    parser.add_argument("--scratch-dir", type=Path)
    compute_diversity(**vars(parser.parse_args()))


if __name__ == "__main__":
    main()
