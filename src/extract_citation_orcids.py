"""Build a lookup of citation names by ORCID.

Run with poetry run python -m src.extract_citation_orcids.
Read the JSON authors column in batches. Write one row per valid ORCID
when its names agree, and one row per observed name pair when they conflict.
A conflict means that at least one name field has multiple nonblank values
after ignoring case, whitespace differences, and Unicode composition.
For a conflicting ORCID, each observed pair retains its original association
between given name and surname, including any missing field.
"""

import argparse
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

if __package__:
    from .lib import duckdb_batches
else:
    from lib import duckdb_batches


PARTITIONS = 32
OUTPUT_SCHEMA = pa.schema([
    ("orcid", pa.string()),
    ("given", pa.string()),
    ("surname", pa.string()),
    ("name_conflict", pa.bool_()),
])


def stage_names(db, citations, scratch, batch_rows, output_directory):
    """Stage per-batch name summaries for each well-formed ORCID."""
    db.execute("SET VARIABLE orcid_partitions = ?", [PARTITIONS])
    db.execute(r"""
        CREATE TEMP MACRO clean_text(value) AS CASE WHEN json_type(value) = 'VARCHAR' THEN
            nullif(trim(regexp_replace(nfc_normalize(json_extract_string(value, '$')),
                                       '[\s\p{Z}]+', ' ', 'g')), '')
        END;
    """)
    scanned = staged = 0
    input_rows = citations.metadata.num_rows
    for batch in citations.iter_batches(batch_size=batch_rows, columns=["authors"]):
        duckdb_batches.check_disk_space(output_directory)
        db.register("citation_batch", batch)
        try:
            written, = db.execute(r"""
                COPY (
                    WITH bylines AS (
                        SELECT unnest(json_transform(
                            try_cast(authors AS JSON),
                            '[{"orcid":"JSON","given":"JSON","first":"JSON",
                               "family":"JSON","surname":"JSON","last":"JSON"}]'
                        )) AS author
                        FROM citation_batch
                    ), names AS (
                        SELECT regexp_replace(upper(clean_text(author.orcid)),
                                              '^HTTPS?://ORCID\.ORG/', '') AS orcid_text,
                               coalesce(clean_text(author.given), clean_text(author.first)) AS given,
                               coalesce(clean_text(author.family), clean_text(author.surname),
                                        clean_text(author.last)) AS surname
                        FROM bylines
                        WHERE author.orcid IS NOT NULL
                    ), valid_shape AS (
                        SELECT replace(orcid_text, '-', '') AS digits, given, surname
                        FROM names
                        WHERE regexp_full_match(orcid_text,
                            '[0-9]{15}[0-9X]|([0-9]{4}-){3}[0-9]{3}[0-9X]')
                    )
                    SELECT digits, hash(digits) % getvariable('orcid_partitions') AS bucket,
                           lower(given) AS given_key, lower(surname) AS surname_key,
                           min(given) AS given, min(surname) AS surname
                    FROM valid_shape
                    GROUP BY digits, given_key, surname_key
                ) TO $path (FORMAT PARQUET, COMPRESSION ZSTD, PARTITION_BY (bucket), APPEND)
            """, {"path": str(scratch)}).fetchall()[0]
        finally:
            db.unregister("citation_batch")
        staged += written
        scanned += batch.num_rows
        print(f"Scanned {scanned:,} of {input_rows:,} citation rows.", flush=True)
    if scanned != input_rows:
        raise ValueError("Scanned citation row count differs from input")
    return staged


def write_names(db, scratch, writer, output_directory):
    """Combine names across batches, keep valid check digits, and report counts."""
    # ORCID uses ISO 7064 MOD 11-2. Accumulate the first 15 digits, then
    # compare the computed check character with the final character.
    # https://support.orcid.org/hc/en-us/articles/360006897674
    db.execute("""
        CREATE TEMP MACRO orcid_check_digit(digits) AS (
            (12 - list_reduce(
                range(1, 16), lambda total, i: (total + cast(digits[i] AS BIGINT)) * 2, 0
            ) % 11) % 11
        )
    """)
    written = orcids = conflicts = invalid = 0
    for bucket in sorted(scratch.glob("bucket=*")):
        duckdb_batches.check_disk_space(output_directory)
        paths = sorted(bucket.glob("*.parquet"))
        db.execute("""
            CREATE TEMP TABLE name_pairs AS
            SELECT digits, given_key, surname_key, min(given) AS given, min(surname) AS surname
            FROM read_parquet(?)
            GROUP BY digits, given_key, surname_key
        """, [[str(path) for path in paths]])
        db.execute("""
            CREATE TEMP TABLE orcid_summary AS
            SELECT digits, min(given) AS given, min(surname) AS surname,
                   coalesce(min(given_key) <> max(given_key), false)
                       OR coalesce(min(surname_key) <> max(surname_key), false) AS name_conflict,
                   countif(given_key IS NOT NULL OR surname_key IS NOT NULL) AS named_pairs,
                   orcid_check_digit(digits) = CASE WHEN digits[16] = 'X' THEN 10
                       ELSE cast(digits[16] AS BIGINT) END AS valid_checksum
            FROM name_pairs
            GROUP BY digits
        """)
        valid_count, conflict_count, invalid_count, expected_rows = db.execute("""
            SELECT countif(valid_checksum), countif(valid_checksum AND name_conflict),
                   countif(NOT valid_checksum),
                   coalesce(sum(CASE WHEN name_conflict THEN named_pairs ELSE 1 END)
                       FILTER (WHERE valid_checksum), 0)
            FROM orcid_summary
        """).fetchall()[0]
        orcids += valid_count or 0
        conflicts += conflict_count or 0
        invalid += invalid_count or 0
        bucket_rows = 0
        # Complementary partial names can be combined when all values agree.
        # For conflicts, preserve observed pairs and omit nameless occurrences.
        with db.sql("""
            WITH output_names AS (
                SELECT digits, given, surname, name_conflict
                FROM orcid_summary
                WHERE valid_checksum AND NOT name_conflict
                UNION ALL
                SELECT p.digits, p.given, p.surname, s.name_conflict
                FROM name_pairs p JOIN orcid_summary s USING (digits)
                WHERE s.valid_checksum AND s.name_conflict
                  AND (p.given IS NOT NULL OR p.surname IS NOT NULL)
            )
            SELECT substr(digits, 1, 4) || '-' || substr(digits, 5, 4) || '-' ||
                   substr(digits, 9, 4) || '-' || substr(digits, 13, 4) AS orcid,
                   given, surname, name_conflict
            FROM output_names
        """).to_arrow_reader(65_536) as reader:
            for batch in reader:
                duckdb_batches.check_disk_space(output_directory)
                writer.write_batch(batch)
                bucket_rows += batch.num_rows
        if bucket_rows != expected_rows:
            raise ValueError("Written name rows do not match the ORCID summary")
        written += bucket_rows
        db.execute("DROP TABLE orcid_summary")
        db.execute("DROP TABLE name_pairs")
        for path in paths:
            path.unlink()
    return written, orcids, conflicts, invalid


def extract_orcids(source_path, output, *, batch_rows=250_000, memory_limit="4GB", threads=4):
    """Validate and publish the result atomically without overwriting existing files."""
    if min(batch_rows, threads) < 1:
        raise ValueError("Batch size and thread count must be positive")
    if output.exists():
        raise FileExistsError(f"Output already exists at {output}")
    output.parent.mkdir(parents=True, exist_ok=True)
    duckdb_batches.check_disk_space(output.parent)
    with (pq.ParquetFile(source_path) as citations,
          TemporaryDirectory(dir=output.parent) as directory,
          duckdb.connect() as db):
        schema = citations.schema_arrow
        if "authors" not in schema.names or schema.field("authors").type not in (
            pa.string(), pa.large_string()
        ):
            raise ValueError("Expected a JSON string authors column")
        scratch = Path(directory)
        duckdb_batches.configure_connection(db, scratch, memory_limit, threads)
        print(f"Reading author ORCIDs from {source_path}.", flush=True)
        staged = stage_names(db, citations, scratch / "names", batch_rows, output.parent)
        partial = scratch / "orcids.parquet"
        output_schema = OUTPUT_SCHEMA.with_metadata({
            "citations_input": str(source_path),
            "citation_rows": str(citations.metadata.num_rows),
            "name_conflict_rule": "Distinct nonblank name values after NFC, whitespace and case normalization",
            "row_grain": "One row per ORCID if names agree, otherwise one per observed name pair",
        })
        print("Combining names across batches and validating ORCIDs.", flush=True)
        with pq.ParquetWriter(partial, output_schema, compression="zstd") as writer:
            written, orcids, conflicts, invalid = write_names(
                db, scratch / "names", writer, output.parent
            )
        with pq.ParquetFile(partial) as result:
            if (result.metadata.num_rows != written or written + invalid > staged
                    or not result.schema_arrow.equals(output_schema, check_metadata=True)):
                raise ValueError("Unexpected ORCID output row count or schema")
        output.hardlink_to(partial)
    print(f"Wrote {written:,} name rows for {orcids:,} distinct ORCIDs to {output}. "
          f"{conflicts:,} ORCIDs had name conflicts. Excluded {invalid:,} IDs with invalid check digits. "
          "Malformed ID formats were also excluded.", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=Path("inputs/citations.parquet"))
    parser.add_argument("--output", type=Path, default=Path("outputs/orcids.parquet"))
    parser.add_argument("--batch-rows", type=int, default=250_000)
    parser.add_argument("--memory-limit", default="4GB")
    parser.add_argument("--threads", type=int, default=4)
    args = parser.parse_args()
    extract_orcids(args.input, args.output, batch_rows=args.batch_rows,
                   memory_limit=args.memory_limit, threads=args.threads)


if __name__ == "__main__":
    main()
