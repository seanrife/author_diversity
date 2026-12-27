"""Map the study DOI list to OpenAlex primary-topic field codes.

Run with poetry run python src/map_openalex_fields.py. Read the pinned
OpenAlex Works Parquet snapshot in file batches. Each pass keeps matches
for a group of DOI partitions so temporary files stay bounded. Fewer
partitions per pass require more scans of the snapshot.
"""

import argparse
import csv
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

if __package__:
    from .lib import doi, duckdb_batches, openalex
else:
    from lib import doi, duckdb_batches, openalex


SNAPSHOT_DATE = "2026-10-14"
OUTPUT_SCHEMA = pa.schema([("doi", pa.string()), ("field_id", pa.int32())])


def read_field_codes(path):
    """Read the integer field IDs used in the study's field dictionary."""
    with path.open(newline="", encoding="utf-8-sig") as file:
        rows = csv.DictReader(file)
        if not rows.fieldnames or "field_id" not in rows.fieldnames:
            raise ValueError(f"Expected a field_id column in {path}")
        codes = [int(row["field_id"]) for row in rows]
    if not codes or len(codes) != len(set(codes)):
        raise ValueError(f"Expected a nonempty list of unique field IDs in {path}")
    return codes


def stage_fields(db, works_files, destination, file_batch_size, disk_paths):
    """Stage matched DOIs and their primary field, keeping null fields."""
    for start in range(0, len(works_files), file_batch_size):
        duckdb_batches.check_disk_space(*disk_paths)
        batch = works_files[start:start + file_batch_size]
        end = start + len(batch)
        print(f"Reading Works files {start + 1:,}–{end:,} of {len(works_files):,}.", flush=True)
        written, = db.execute(r"""
            COPY (
                WITH matches AS (
                    SELECT normalize_doi(w.doi) AS doi_key, w.primary_topic.field.id AS field_uri
                    FROM read_parquet($files, hive_partitioning = false) w
                    SEMI JOIN study_keys s ON normalize_doi(w.doi) = s.doi_key
                    WHERE in_pass(doi_bucket(doi_key))
                ), parsed AS (
                    SELECT doi_key, field_uri,
                           try_cast(regexp_extract(field_uri,
                               '^(https?://openalex\.org/fields/)?([0-9]+)$', 2) AS INTEGER) AS field_id
                    FROM matches
                )
                SELECT p.doi_key, doi_bucket(p.doi_key) AS bucket,
                       CASE WHEN p.field_uri IS NOT NULL AND c.field_id IS NULL
                            THEN error('Unknown OpenAlex field ID: ' || p.field_uri)
                            ELSE p.field_id END AS field_id
                FROM parsed p LEFT JOIN field_codes c ON p.field_id = c.field_id
            ) TO $path (FORMAT PARQUET, COMPRESSION ZSTD, PARTITION_BY (bucket), APPEND)
        """, {"files": batch, "path": str(destination)}).fetchall()[0]
        print(f"Staged {written:,} matching Works rows.", flush=True)


def join_partition(db, study_files, field_files):
    """Return one row per original input row, including unresolved matches."""
    db.read_parquet(study_files, hive_partitioning=False).create_view("study_partition")
    if field_files:
        db.read_parquet(field_files, hive_partitioning=False).create_view("field_partition")
    else:
        db.sql("SELECT NULL::VARCHAR AS doi_key, NULL::INTEGER AS field_id WHERE false").create_view(
            "field_partition"
        )
    # Several Works rows can share a DOI. A code is usable when all nonnull
    # codes agree, even if another Works row for the DOI has a null field.
    return db.sql("""
        WITH matches AS (
            SELECT doi_key, min(field_id) AS first_field, max(field_id) AS last_field
            FROM field_partition GROUP BY doi_key
        )
        SELECT s.doi, CASE WHEN m.first_field = m.last_field THEN m.first_field END AS field_id,
               CASE WHEN m.doi_key IS NULL THEN 'unmatched'
                    WHEN m.first_field IS NULL THEN 'no_primary_field'
                    WHEN m.first_field <> m.last_field THEN 'conflict'
                    ELSE 'mapped' END AS status
        FROM study_partition s LEFT JOIN matches m ON s.doi_key = m.doi_key
    """).to_arrow_reader(65_536)


def map_fields(
    doi_path, fields_csv, output, works_files, *, partitions=128, partitions_per_pass=16,
    file_batch_size=16, study_batch_rows=2_000_000, memory_limit="4GB", threads=2, scratch_dir=None,
):
    """Validate and publish a DOI-to-field Parquet without overwriting existing files."""
    if min(partitions, partitions_per_pass, file_batch_size, study_batch_rows, threads) < 1:
        raise ValueError("Partition counts, batch sizes and threads must be positive")
    if output.exists():
        raise FileExistsError(f"Output already exists at {output}")
    codes = pa.table({"field_id": pa.array(read_field_codes(fields_csv), type=pa.int32())})
    output.parent.mkdir(parents=True, exist_ok=True)
    scratch_parent = scratch_dir or output.parent
    disk_paths = tuple(dict.fromkeys((output.parent, scratch_parent)))
    duckdb_batches.check_disk_space(*disk_paths)
    schema = OUTPUT_SCHEMA.with_metadata({
        "openalex_snapshot_date": SNAPSHOT_DATE,
        "openalex_manifest": openalex.MANIFEST_URL,
        "openalex_field_path": "primary_topic.field.id",
        "doi_input": str(doi_path),
        "field_dictionary": str(fields_csv),
        "row_grain": "One row per input DOI row; original DOI string retained",
        "field_resolution": "Unique nonnull field across matching Works rows, otherwise null",
    })
    counts = Counter()
    written = 0
    with pq.ParquetFile(doi_path) as study, TemporaryDirectory(dir=output.parent) as directory:
        if ("doi" not in study.schema_arrow.names
                or study.schema_arrow.field("doi").type not in (pa.string(), pa.large_string())):
            raise ValueError(f"Expected a string doi column in {doi_path}")
        input_rows = study.metadata.num_rows
        partial = Path(directory) / "fields.parquet"
        with pq.ParquetWriter(partial, schema, compression="zstd") as writer:
            for first in range(0, partitions if input_rows else 0, partitions_per_pass):
                end = min(first + partitions_per_pass, partitions)
                print(f"Processing DOI partitions {first + 1:,}–{end:,} of {partitions:,}.", flush=True)
                with TemporaryDirectory(dir=scratch_parent) as scratch_dirname, duckdb.connect() as db:
                    scratch = Path(scratch_dirname)
                    study_path, field_path = scratch / "study", scratch / "fields"
                    duckdb_batches.configure_pass(db, scratch, first, end, memory_limit, threads)
                    doi.register_doi_macros(db, partitions)
                    staged = doi.partition_study(db, study, study_path, study_batch_rows, disk_paths)
                    if not staged:
                        continue
                    if doi.create_study_keys(db, study_path):
                        db.register("field_codes", codes)
                        stage_fields(db, works_files, field_path, file_batch_size, disk_paths)
                    db.execute("DROP TABLE study_keys")
                    before = written
                    for bucket in sorted(study_path.glob("bucket=*")):
                        study_files = sorted(str(path) for path in bucket.glob("*.parquet"))
                        field_files = sorted(str(path) for path in (field_path / bucket.name).glob("*.parquet"))
                        duckdb_batches.check_disk_space(*disk_paths)
                        with join_partition(db, study_files, field_files) as reader:
                            for batch in reader:
                                duckdb_batches.check_disk_space(*disk_paths)
                                writer.write_batch(batch.select(schema.names))
                                written += batch.num_rows
                                for pair in pc.value_counts(batch.column("status")).to_pylist():
                                    counts[pair["values"]] += pair["counts"]
                    if written - before != staged:
                        raise ValueError("Joined rows differ from the staged DOI row count")
                print(f"Wrote {written:,} of {input_rows:,} DOI rows so far.", flush=True)
        with pq.ParquetFile(partial) as result:
            if (result.metadata.num_rows != input_rows or sum(counts.values()) != input_rows
                    or not result.schema_arrow.equals(schema, check_metadata=True)):
                raise ValueError("Unexpected DOI field mapping row count or schema")
        output.hardlink_to(partial)
    print(f"Wrote {written:,} rows to {output}. {counts['mapped']:,} mapped, "
          f"{counts['unmatched']:,} unmatched, {counts['no_primary_field']:,} with no primary field, "
          f"and {counts['conflict']:,} with conflicting fields.", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dois", type=Path, default=Path("outputs/doi_list.parquet"))
    parser.add_argument("--fields-csv", type=Path, default=Path("inputs/openalex_fields.csv"))
    parser.add_argument("--output", type=Path, default=Path("outputs/doi_openalex_fields.parquet"))
    parser.add_argument("--partitions-per-pass", type=int, default=16)
    parser.add_argument("--file-batch-size", type=int, default=16)
    parser.add_argument("--memory-limit", default="4GB")
    parser.add_argument("--threads", type=int, default=2)
    parser.add_argument("--scratch-dir", type=Path)
    args = parser.parse_args()
    map_fields(
        args.dois, args.fields_csv, args.output, openalex.snapshot_files(SNAPSHOT_DATE),
        partitions_per_pass=args.partitions_per_pass, file_batch_size=args.file_batch_size,
        memory_limit=args.memory_limit, threads=args.threads, scratch_dir=args.scratch_dir,
    )


if __name__ == "__main__":
    main()
