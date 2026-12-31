"""Shared DOI matching and partitioning for the study's DuckDB workflows."""

from time import monotonic

from . import duckdb_batches


def author_exclusion_path(authors):
    """Locate the companion DOI list for a merged author export."""
    return authors.with_name(f"{authors.stem}_excluded_dois.parquet")


def register_doi_macros(db, partitions):
    """Register DOI normalization and bucketing on a fresh DuckDB connection.

    Match bare DOIs, DOI URLs and doi: prefixes case-insensitively. Blank
    keys become NULL. Hash the normalized key so spelling variants share
    a partition. Joins still compare the full key to resolve hash collisions.
    """
    db.execute("SET VARIABLE partition_count = ?", [partitions])
    db.execute(r"""
        CREATE TEMP MACRO normalize_doi(value) AS nullif(
            trim(regexp_replace(lower(trim(value)), '^(https?://(dx\.)?doi\.org/|doi:)', '')),
            ''
        );
        CREATE TEMP MACRO doi_bucket(key) AS
            hash(key) % getvariable('partition_count');
    """)


def partition_study(db, study, destination, study_batch_rows, disk_paths):
    """Stage study rows whose DOI buckets fall in the current pass.

    Call duckdb_batches.configure_pass and register_doi_macros first.
    Retain the original DOI alongside its normalized key, including rows
    with missing keys, so callers can reconcile counts with the input.
    """
    started = monotonic()
    input_rows = study.metadata.num_rows
    print(f"Scanning {input_rows:,} study DOI rows for this pass.", flush=True)
    scanned_rows = staged_rows = 0
    for batch in study.iter_batches(batch_size=study_batch_rows, columns=["doi"]):
        duckdb_batches.check_disk_space(*disk_paths)
        db.register("study_batch", batch)
        try:
            written, = db.execute("""
                COPY (
                    SELECT doi, normalize_doi(doi) AS doi_key, doi_bucket(doi_key) AS bucket
                    FROM study_batch
                    WHERE in_pass(bucket)
                ) TO $path (FORMAT PARQUET, COMPRESSION ZSTD, PARTITION_BY (bucket), APPEND)
            """, {"path": str(destination)}).fetchall()[0]
        finally:
            db.unregister("study_batch")
        scanned_rows += batch.num_rows
        staged_rows += written
        print(f"Scanned {scanned_rows:,} of {input_rows:,} study rows and staged "
              f"{staged_rows:,} for this pass in {monotonic() - started:.1f}s.", flush=True)
    if scanned_rows != input_rows:
        raise ValueError("Scanned study row count differs from input")
    return staged_rows


def create_study_keys(db, study_path):
    """Materialize distinct nonblank keys for this pass and return their count.

    The caller controls how long to retain the original rows and duplicates
    needed for reporting or for a later join back to the study data.
    """
    count, = db.execute("""
        CREATE TEMP TABLE study_keys AS
        SELECT DISTINCT doi_key FROM read_parquet(?, hive_partitioning = false)
        WHERE doi_key IS NOT NULL
    """, [str(study_path / "bucket=*" / "*.parquet")]).fetchall()[0]
    return count
