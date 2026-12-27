"""Build orcids.parquet from citation and OpenAlex name observations.

Both inputs are processed in batches. Keep name variants and their sources.
An OpenAlex name stays unsplit unless a citation surname provides a unique
boundary and the OpenAlex identity evidence supports using it.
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
    ("full_name", pa.string()),
    ("name_source", pa.string()),
    ("orcid_disagreement", pa.bool_()),
    ("byline_compatible", pa.bool_()),
])
OPENALEX_COLUMNS = ["raw_author_name", "raw_orcid", "author_display_name", "author_orcid"]


def register_name_macros(db):
    """Normalize name whitespace and recognize valid ORCID strings."""
    db.execute("SET VARIABLE orcid_partitions = ?", [PARTITIONS])
    db.execute(r"""
        CREATE TEMP MACRO tidy_text(value) AS
            nullif(trim(regexp_replace(nfc_normalize(value), '[\s\p{Z}]+', ' ', 'g')), '');
        CREATE TEMP MACRO clean_text(value) AS CASE WHEN json_type(value) = 'VARCHAR' THEN
            tidy_text(json_extract_string(value, '$'))
        END;
        CREATE TEMP MACRO orcid_digits(value) AS CASE
            WHEN regexp_full_match(value, '[0-9]{15}[0-9X]|([0-9]{4}-){3}[0-9]{3}[0-9X]')
            THEN replace(value, '-', '')
        END;
        CREATE TEMP MACRO orcid_text(value) AS
            regexp_replace(upper(tidy_text(value)), '^HTTPS?://ORCID\.ORG/', '');
        -- ISO 7064 MOD 11-2. Accumulate the first 15 digits, then check the
        -- final character. https://support.orcid.org/hc/en-us/articles/360006897674
        CREATE TEMP MACRO valid_checksum(digits) AS
            (12 - list_reduce(range(1, 16), lambda total, i:
                (total + cast(digits[i] AS BIGINT)) * 2, 0) % 11) % 11
            = CASE WHEN digits[16] = 'X' THEN 10 ELSE cast(digits[16] AS BIGINT) END;
        CREATE TEMP MACRO formatted_orcid(digits) AS
            substr(digits, 1, 4) || '-' || substr(digits, 5, 4) || '-' ||
            substr(digits, 9, 4) || '-' || substr(digits, 13, 4);
    """)


def stage_citation_names(db, citations, scratch, batch_rows, output_directory):
    """Stage per-batch name summaries for each well-formed ORCID."""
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
                        SELECT orcid_digits(orcid_text(clean_text(author.orcid))) AS digits,
                               coalesce(clean_text(author.given), clean_text(author.first)) AS given,
                               coalesce(clean_text(author.family), clean_text(author.surname),
                                        clean_text(author.last)) AS surname
                        FROM bylines
                        WHERE author.orcid IS NOT NULL
                    )
                    SELECT DISTINCT digits, hash(digits) % getvariable('orcid_partitions') AS bucket,
                           given, surname, NULL::VARCHAR AS full_name, 'citations' AS name_source,
                           false AS orcid_disagreement, NULL::BOOLEAN AS byline_compatible
                    FROM names WHERE digits IS NOT NULL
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


def stage_openalex_names(db, works, scratch, batch_rows, output_directory):
    """Stage source-specific ORCID and full-name pairs from OpenAlex."""
    db.execute(r"""
        CREATE TEMP MACRO name_tokens(value) AS
            regexp_split_to_array(lower(trim(regexp_replace(value, '[. ,\-]+', ' ', 'g'))), ' ');
        CREATE TEMP MACRO compatible_profile(raw_tokens, profile_tokens) AS coalesce(
            len(raw_tokens) >= 2 AND len(raw_tokens) = len(profile_tokens)
            AND raw_tokens[-1] = profile_tokens[-1]
            AND list_reduce(list_transform(list_zip(raw_tokens, profile_tokens), lambda names:
                names[1] = names[2] OR (length(names[1]) = 1 AND starts_with(names[2], names[1]))
            ), lambda compatible, token_matches: compatible AND token_matches, true), false
        );
    """)
    scanned = staged = 0
    for batch in works.iter_batches(batch_size=batch_rows, columns=OPENALEX_COLUMNS):
        duckdb_batches.check_disk_space(output_directory)
        db.register("openalex_batch", batch)
        try:
            count, = db.execute("""
                COPY (
                    WITH bylines AS (
                        SELECT tidy_text(raw_author_name) AS raw_name,
                               tidy_text(author_display_name) AS profile_name,
                               orcid_digits(orcid_text(raw_orcid)) AS raw_id,
                               orcid_digits(orcid_text(author_orcid)) AS profile_id
                        FROM openalex_batch
                    ), evidence AS (
                        SELECT raw_id AS digits, raw_name AS full_name, 'openalex_raw' AS name_source,
                               coalesce(raw_id <> profile_id, false) AS orcid_disagreement,
                               NULL::BOOLEAN AS byline_compatible
                        FROM bylines WHERE raw_id IS NOT NULL
                        UNION ALL
                        SELECT profile_id, profile_name, 'openalex_profile',
                               coalesce(raw_id <> profile_id, false),
                               compatible_profile(name_tokens(raw_name), name_tokens(profile_name))
                        FROM bylines WHERE profile_id IS NOT NULL
                    )
                    SELECT DISTINCT digits, hash(digits) % getvariable('orcid_partitions') AS bucket,
                           NULL::VARCHAR AS given, NULL::VARCHAR AS surname,
                           full_name, name_source, orcid_disagreement, byline_compatible
                    FROM evidence
                ) TO $path (FORMAT PARQUET, COMPRESSION ZSTD, PARTITION_BY (bucket), APPEND)
            """, {"path": str(scratch)}).fetchall()[0]
        finally:
            db.unregister("openalex_batch")
        staged += count
        scanned += batch.num_rows
        print(f"Scanned {scanned:,} of {works.metadata.num_rows:,} OpenAlex author rows.", flush=True)
    if scanned != works.metadata.num_rows:
        raise ValueError("Scanned OpenAlex author row count differs from input")
    return staged


def write_combined_names(db, scratch, writer, output_directory):
    """Write distinct observations and recompute conflicts on structured fields."""
    written = orcids = conflicts = invalid = 0
    for bucket in sorted(scratch.glob("bucket=*")):
        duckdb_batches.check_disk_space(output_directory)
        paths = sorted(bucket.glob("*.parquet"))
        db.execute("""
            CREATE TEMP TABLE observations AS
            SELECT row_number() OVER () AS observation_id, observed.*
            FROM (
                SELECT digits, min(given) AS given, min(surname) AS surname,
                       min(full_name) AS full_name, name_source, orcid_disagreement, byline_compatible
                FROM read_parquet(?)
                GROUP BY digits, lower(given), lower(surname), lower(full_name), name_source,
                         orcid_disagreement, byline_compatible
            ) observed
        """, [[str(path) for path in paths]])
        invalid += db.execute("""
            SELECT count(DISTINCT digits) FROM observations WHERE NOT valid_checksum(digits)
        """).fetchall()[0][0]

        # A surname from the same ORCID may anchor either "given surname"
        # or "surname, given". Multiple possible boundaries leave the name
        # unsplit. Disagreeing IDs and incompatible profiles only supply
        # full-name evidence.
        db.execute("""
            CREATE TEMP TABLE resolved AS
            WITH citation_surnames AS (
                SELECT digits, lower(tidy_text(surname)) AS surname_key, min(surname) AS surname
                FROM observations WHERE name_source = 'citations' AND surname IS NOT NULL
                GROUP BY digits, surname_key
            ), splits AS (
                SELECT o.observation_id, s.surname, CASE
                    WHEN starts_with(lower(o.full_name), s.surname_key || ',')
                        THEN trim(substr(o.full_name, length(s.surname_key) + 2))
                    WHEN ends_with(lower(o.full_name), ' ' || s.surname_key)
                        THEN trim(left(o.full_name, length(o.full_name) - length(s.surname_key) - 1))
                END AS given
                FROM observations o JOIN citation_surnames s USING (digits)
                WHERE NOT o.orcid_disagreement
                  AND (o.name_source = 'openalex_raw' OR
                       (o.name_source = 'openalex_profile' AND o.byline_compatible))
            ), unique_splits AS (
                SELECT observation_id, min(given) AS given, min(surname) AS surname
                FROM splits
                WHERE given <> '' AND NOT contains(given, ',')
                GROUP BY observation_id HAVING count(*) = 1
            )
            SELECT o.digits, coalesce(o.given, s.given) AS given,
                   coalesce(o.surname, s.surname) AS surname, o.full_name, o.name_source,
                   o.orcid_disagreement, o.byline_compatible
            FROM observations o LEFT JOIN unique_splits s USING (observation_id)
            WHERE valid_checksum(o.digits)
        """)
        db.execute("""
            CREATE TEMP TABLE name_status AS
            SELECT digits,
                   coalesce(min(lower(tidy_text(given))) <> max(lower(tidy_text(given))), false)
                       OR coalesce(min(lower(tidy_text(surname))) <> max(lower(tidy_text(surname))), false)
                       AS name_conflict
            FROM resolved
            GROUP BY digits
        """)
        distinct_count, conflict_count = db.execute("""
            SELECT count(*), coalesce(countif(name_conflict), 0) FROM name_status
        """).fetchall()[0]
        orcids += distinct_count
        conflicts += conflict_count
        expected, = db.execute("SELECT count(*) FROM resolved").fetchall()[0]
        bucket_rows = 0
        with db.sql("""
            SELECT formatted_orcid(digits) AS orcid, r.given, r.surname, s.name_conflict,
                   r.full_name, r.name_source, r.orcid_disagreement, r.byline_compatible
            FROM resolved r JOIN name_status s USING (digits)
        """).to_arrow_reader(65_536) as reader:
            for batch in reader:
                duckdb_batches.check_disk_space(output_directory)
                writer.write_batch(batch)
                bucket_rows += batch.num_rows
        if bucket_rows != expected:
            raise ValueError("Written name rows do not match the combined observations")
        written += bucket_rows
        for table in ("name_status", "resolved", "observations"):
            db.execute(f"DROP TABLE {table}")
        for path in paths:
            path.unlink()
    return written, orcids, conflicts, invalid


def extract_orcids(
    citations_path, openalex_path, output, *, batch_rows=250_000, memory_limit="4GB", threads=4,
):
    """Validate both inputs and publish the lookup without overwriting a file."""
    if min(batch_rows, threads) < 1:
        raise ValueError("Batch size and thread count must be positive")
    if output.exists():
        raise FileExistsError(f"Output already exists at {output}. Choose a new --output path.")
    output.parent.mkdir(parents=True, exist_ok=True)
    duckdb_batches.check_disk_space(output.parent)
    with (
        pq.ParquetFile(citations_path) as citations,
        pq.ParquetFile(openalex_path) as works,
        TemporaryDirectory(dir=output.parent) as directory,
        duckdb.connect() as db,
    ):
        string_types = (pa.string(), pa.large_string())
        for source, path, columns in (
            (citations, citations_path, ["authors"]),
            (works, openalex_path, OPENALEX_COLUMNS),
        ):
            schema = source.schema_arrow
            for column in columns:
                if column not in schema.names or schema.field(column).type not in string_types:
                    raise ValueError(f"Expected a string {column} column in {path}")

        metadata = {
            "citations_input": str(citations_path),
            "citation_rows": str(citations.metadata.num_rows),
            "openalex_input": str(openalex_path),
            "openalex_author_rows": str(works.metadata.num_rows),
            "name_conflict_rule": "Distinct nonblank structured fields after NFC, whitespace and case normalization",
            "row_grain": "Distinct name and source observations per ORCID",
        }
        snapshot_date = (works.schema_arrow.metadata or {}).get(b"openalex_snapshot_date")
        if snapshot_date is not None:
            metadata["openalex_snapshot_date"] = snapshot_date
        output_schema = OUTPUT_SCHEMA.with_metadata(metadata)

        scratch = Path(directory)
        staged_names = scratch / "names"
        partial = scratch / "orcids.parquet"
        duckdb_batches.configure_connection(db, scratch, memory_limit, threads)
        register_name_macros(db)
        print(f"Reading author ORCIDs from {citations_path}.", flush=True)
        staged = stage_citation_names(db, citations, staged_names, batch_rows, output.parent)
        print(f"Reading author ORCIDs from {openalex_path}.", flush=True)
        staged += stage_openalex_names(db, works, staged_names, batch_rows, output.parent)

        print("Combining names across batches and validating ORCIDs.", flush=True)
        with pq.ParquetWriter(partial, output_schema, compression="zstd") as writer:
            written, orcids, conflicts, invalid = write_combined_names(
                db, staged_names, writer, output.parent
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
    parser.add_argument("--input", type=Path, default=Path("inputs/citations.parquet"),
                        help="Citation Parquet with the JSON authors column")
    parser.add_argument("--openalex", type=Path, default=Path("outputs/openalex_authors.parquet"),
                        help="Author rows from fetch_openalex_authors.py")
    parser.add_argument("--output", type=Path, default=Path("outputs/orcids.parquet"))
    parser.add_argument("--batch-rows", type=int, default=250_000)
    parser.add_argument("--memory-limit", default="4GB")
    parser.add_argument("--threads", type=int, default=4)
    args = parser.parse_args()
    extract_orcids(args.input, args.openalex, args.output, batch_rows=args.batch_rows,
                   memory_limit=args.memory_limit, threads=args.threads)


if __name__ == "__main__":
    main()
