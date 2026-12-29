"""Join citation, diversity, and OpenAlex field data into study_data.parquet.

Keep one row for every input citation row. Preserve the original DOI and
use its normalized form for matching. Missing enrichment stays null.
Count the positions in the original citation authors array, including
positions without names. An empty array counts as zero. Missing, invalid,
or non-array JSON yields a null count.

Stage only a range of DOI partitions at a time. Process and discard each
staged partition before starting the next range. The final output needs
room for the original citation columns as well as the new columns.
"""

import argparse
import csv
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

if __package__:
    from .lib import doi, duckdb_batches
else:
    from lib import doi, duckdb_batches


ADDED_FIELDS = [
    pa.field("gender_blau", pa.float64()),
    pa.field("ethnicity_blau", pa.float64()),
    pa.field("field_name", pa.string()),
    pa.field("domain_name", pa.string()),
    pa.field("author_count", pa.int64()),
]


def read_field_dictionary(path):
    """Load the CSV mapping from a unique integer field code to two labels."""
    records = []
    seen = set()
    with path.open(encoding="utf-8-sig", newline="") as source:
        reader = csv.DictReader(source)
        if not {"field_id", "field_name", "domain_name"}.issubset(reader.fieldnames or ()):
            raise ValueError(f"Expected field_id, field_name, and domain_name in {path}")
        for row in reader:
            try:
                code = int(row["field_id"])
            except (TypeError, ValueError) as exc:
                raise ValueError(f"Invalid field code in {path} at line {reader.line_num}") from exc
            field = (row["field_name"] or "").strip()
            domain = (row["domain_name"] or "").strip()
            if code in seen or not field or not domain:
                raise ValueError(f"Duplicate code or missing label in {path} at line {reader.line_num}")
            seen.add(code)
            records.append({"field_id": code, "field_name": field, "domain_name": domain})
    if not records:
        raise ValueError(f"No field codes found in {path}")
    return pa.Table.from_pylist(records, schema=pa.schema([
        ("field_id", pa.int32()), ("field_name", pa.string()), ("domain_name", pa.string()),
    ]))


def inspect_input(path, required):
    """Return the schema and footer row count after validating join columns."""
    with pq.ParquetFile(path) as source:
        schema = source.schema_arrow
        for name, allowed in required.items():
            if name not in schema.names or schema.field(name).type not in allowed:
                raise ValueError(f"Unexpected or missing {name} column in {path}")
        return schema, source.metadata.num_rows


def stage_source(db, source, destination, columns, *, keep_unkeyed=False, condition="true"):
    """Partition a projected set of columns using the shared DOI normalization."""
    # Stage unmatched blank citation keys in one bucket so those rows survive
    # the left joins. Skip blank keys in the two lookup sources.
    print(f"Reading {source}.", flush=True)
    [(written,)] = db.execute(f"""
        COPY (
            SELECT {columns}, normalize_doi(doi) AS doi_key,
                   doi_bucket(coalesce(doi_key, '')) AS bucket
            FROM read_parquet($source, hive_partitioning = false)
            WHERE in_pass(bucket) AND (doi_key IS NOT NULL OR $keep_unkeyed)
                AND ({condition})
        ) TO $destination (FORMAT PARQUET, COMPRESSION ZSTD, PARTITION_BY (bucket))
    """, {"source": str(source), "destination": str(destination), "keep_unkeyed": keep_unkeyed}).fetchall()
    return written


def create_lookups(db, diversity_files, field_files):
    """Build at most one row per normalized DOI on each right side of the join."""
    if diversity_files:
        # The diversity export is paper-level. Reject duplicate keys rather
        # than silently picking a score or allowing a many-to-many join.
        db.execute("""
            CREATE TEMP TABLE diversity_lookup AS
            SELECT doi_key,
                   CASE WHEN count(*) = 1 THEN max(gender_blau)
                        ELSE error('Duplicate DOI in diversity input: ' || doi_key) END AS gender_blau,
                   max(ethnicity_blau) AS ethnicity_blau
            FROM read_parquet(?, hive_partitioning = false)
            GROUP BY doi_key
        """, [diversity_files])
    else:
        db.execute("CREATE TEMP TABLE diversity_lookup (doi_key VARCHAR, gender_blau DOUBLE, ethnicity_blau DOUBLE)")

    if field_files:
        # The field map preserves citation row multiplicity. Repeated
        # copies of the same code are safe, but conflicting codes are not.
        db.execute("""
            CREATE TEMP TABLE field_lookup AS
            WITH codes AS (
                SELECT doi_key,
                       CASE WHEN min(field_id) = max(field_id) THEN min(field_id)
                            ELSE error('Conflicting OpenAlex field codes for DOI: ' || doi_key) END AS field_id
                FROM read_parquet(?, hive_partitioning = false)
                GROUP BY doi_key
            )
            SELECT c.doi_key,
                   CASE WHEN f.field_id IS NULL THEN error('Field code missing from CSV: ' || c.field_id)
                        ELSE f.field_name END AS field_name,
                   f.domain_name
            FROM codes c LEFT JOIN field_dictionary f USING (field_id)
        """, [field_files])
    else:
        db.execute("CREATE TEMP TABLE field_lookup (doi_key VARCHAR, field_name VARCHAR, domain_name VARCHAR)")


def write_bucket(db, writer, schema, citation_files, diversity_files, field_files, disk_paths):
    """Write original citation columns and their optional enrichment for one bucket."""
    create_lookups(db, diversity_files, field_files)
    written = 0
    # TRY_CAST turns malformed JSON into null. json_array_length alone
    # would report zero for valid JSON values that are not arrays.
    with db.sql("""
        WITH citations AS (
            SELECT *, try_cast(authors AS JSON) AS parsed_byline
            FROM read_parquet(?, hive_partitioning = false)
        )
        SELECT c.* EXCLUDE (doi_key, parsed_byline), d.gender_blau, d.ethnicity_blau,
               f.field_name, f.domain_name,
               CASE WHEN json_type(c.parsed_byline) = 'ARRAY'
                    THEN json_array_length(c.parsed_byline)::BIGINT END AS author_count
        FROM citations c
        LEFT JOIN diversity_lookup d USING (doi_key)
        LEFT JOIN field_lookup f USING (doi_key)
    """, params=[citation_files]).to_arrow_reader(65_536) as reader:
        for batch in reader:
            duckdb_batches.check_disk_space(*disk_paths)
            if not batch.schema.equals(schema):
                batch = batch.cast(schema)
            writer.write_batch(batch)
            written += batch.num_rows
    db.execute("DROP TABLE diversity_lookup")
    db.execute("DROP TABLE field_lookup")
    return written


def merge_study_data(citations, diversity, fields, field_dictionary, output, *,
                     partitions=128, partitions_per_pass=32, memory_limit="4GB",
                     threads=4, scratch_dir=None):
    """Write a validated output without overwriting inputs or a previous export."""
    if min(partitions, partitions_per_pass, threads) < 1:
        raise ValueError("Partition counts and threads must be positive")
    if output.exists():
        raise FileExistsError(f"Output already exists at {output}")
    text_types = (pa.string(), pa.large_string())
    citation_schema, citation_rows = inspect_input(citations, {"doi": text_types, "authors": text_types})
    diversity_schema, diversity_rows = inspect_input(diversity, {
        "doi": text_types, "gender_blau": (pa.float64(),), "ethnicity_blau": (pa.float64(),),
    })
    if "author_position" in diversity_schema.names:
        raise ValueError("Expected DOI-level diversity data. Regenerate with compute_diversity.py.")
    fields_schema, field_rows = inspect_input(fields, {"doi": text_types, "field_id": (pa.int32(),)})
    reserved = {"doi_key", "bucket", "parsed_byline", *(field.name for field in ADDED_FIELDS)}
    if collision := reserved.intersection(citation_schema.names):
        raise ValueError(f"Citation columns conflict with merge columns: {', '.join(sorted(collision))}")
    dictionary = read_field_dictionary(field_dictionary)

    metadata = dict(citation_schema.metadata or {})
    metadata.update({
        "citations_input": str(citations), "citations_rows": str(citation_rows),
        "diversity_input": str(diversity), "diversity_rows": str(diversity_rows),
        "fields_input": str(fields), "fields_rows": str(field_rows),
        "field_dictionary": str(field_dictionary),
        "row_grain": "One row per input citation row",
        "doi_match": "Normalized DOI for matching; original citation DOI in output",
        "author_count_rule": "Original citation byline array length; null for missing or unreadable bylines",
    })
    if snapshot := (fields_schema.metadata or {}).get(b"openalex_snapshot_date"):
        metadata["openalex_snapshot_date"] = snapshot
    schema = pa.schema([*citation_schema, *ADDED_FIELDS], metadata=metadata)

    output.parent.mkdir(parents=True, exist_ok=True)
    scratch_parent = scratch_dir or output.parent
    scratch_parent.mkdir(parents=True, exist_ok=True)
    disk_paths = (output.parent, scratch_parent)
    duckdb_batches.check_disk_space(*disk_paths)
    written = 0
    with TemporaryDirectory(dir=output.parent) as publishing:
        partial = Path(publishing) / output.name
        with pq.ParquetWriter(partial, schema, compression="zstd") as writer:
            for first in range(0, partitions if citation_rows else 0, partitions_per_pass):
                end = min(first + partitions_per_pass, partitions)
                print(f"Staging DOI partitions {first + 1}–{end} of {partitions}.", flush=True)
                with TemporaryDirectory(dir=scratch_parent) as directory, duckdb.connect() as db:
                    scratch = Path(directory)
                    duckdb_batches.configure_pass(db, scratch, first, end, memory_limit, threads)
                    doi.register_doi_macros(db, partitions)
                    db.register("field_dictionary", dictionary)
                    citation_stage, diversity_stage, field_stage = (
                        scratch / "citations", scratch / "diversity", scratch / "fields"
                    )
                    duckdb_batches.check_disk_space(*disk_paths)
                    staged = stage_source(db, citations, citation_stage, "*", keep_unkeyed=True)
                    if not staged:
                        continue
                    duckdb_batches.check_disk_space(*disk_paths)
                    stage_source(db, diversity, diversity_stage, "gender_blau, ethnicity_blau")
                    duckdb_batches.check_disk_space(*disk_paths)
                    stage_source(db, fields, field_stage, "field_id", condition="field_id IS NOT NULL")
                    pass_rows = 0
                    for bucket in sorted(citation_stage.glob("bucket=*")):
                        file_groups = [
                            sorted(str(path) for path in (folder / bucket.name).glob("*.parquet"))
                            for folder in (citation_stage, diversity_stage, field_stage)
                        ]
                        pass_rows += write_bucket(db, writer, schema, *file_groups, disk_paths)
                        for files in file_groups:
                            for path in files:
                                Path(path).unlink()
                    if pass_rows != staged:
                        raise ValueError("DOI joins changed the number of citation rows in the pass")
                    written += pass_rows
                print(f"Wrote {written:,} of {citation_rows:,} citation rows.", flush=True)
        with pq.ParquetFile(partial) as result:
            if (written != citation_rows or result.metadata.num_rows != citation_rows
                    or not result.schema_arrow.equals(schema, check_metadata=True)):
                raise ValueError("Merged Parquet rows or schema do not match expectations")
        output.hardlink_to(partial)
    print(f"Wrote {written:,} citation rows to {output}.", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--citations", type=Path, default=Path("inputs/citations.parquet"))
    parser.add_argument("--diversity", type=Path, default=Path("outputs/diversity.parquet"))
    parser.add_argument("--fields", type=Path, default=Path("outputs/doi_openalex_fields.parquet"))
    parser.add_argument("--field-dictionary", type=Path, default=Path("inputs/openalex_fields.csv"))
    parser.add_argument("--output", type=Path, default=Path("outputs/study_data.parquet"))
    parser.add_argument("--partitions", type=int, default=128)
    parser.add_argument("--partitions-per-pass", type=int, default=32,
                        help="Lower this to stage less data per scan")
    parser.add_argument("--memory-limit", default="4GB")
    parser.add_argument("--threads", type=int, default=4)
    parser.add_argument("--scratch-dir", type=Path)
    merge_study_data(**vars(parser.parse_args()))


if __name__ == "__main__":
    main()
