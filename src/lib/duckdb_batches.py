"""DuckDB resource limits and partition ranges for batched Parquet processing."""

from shutil import disk_usage


MIN_FREE_BYTES = 512 * 1024**2


def check_disk_space(*directories):
    """Stop before another batch when a volume is low on free space."""
    for path in directories:
        free_bytes = disk_usage(path).free
        if free_bytes < MIN_FREE_BYTES:
            raise OSError(f"Less than 512 MiB free at {path}. Use fewer partitions per pass "
                          "or provide more space for scratch files and the final output.")


def configure_connection(db, scratch, memory_limit, threads):
    """Keep spill inside the caller's temporary directory for cleanup on exit."""
    db.execute("SET memory_limit = ?", [memory_limit])
    db.execute("SET threads = ?", [threads])
    db.execute("SET temp_directory = ?", [str(scratch / "spill")])
    db.execute("SET max_temp_directory_size = '1GB'")
    db.execute("SET preserve_insertion_order = false")
    db.execute("SET partitioned_write_flush_threshold = 32768")


def configure_pass(db, scratch, first, end, memory_limit, threads):
    """Set up one scan of remote files for the half-open range [first, end)."""
    configure_connection(db, scratch, memory_limit, threads)
    db.execute("SET enable_external_file_cache = false")
    db.execute("SET partitioned_write_max_open_files = 32")
    db.execute("SET VARIABLE first_bucket = ?", [first])
    db.execute("SET VARIABLE end_bucket = ?", [end])
    db.execute("""
        CREATE TEMP MACRO in_pass(bucket) AS
            bucket >= getvariable('first_bucket') AND bucket < getvariable('end_bucket');
    """)
