"""Build orcids.parquet from citation and OpenAlex name observations.

Both inputs are processed in batches. Keep name variants and their sources.
Split eligible OpenAlex names using citation surnames from the same ORCID
when available. Record the parsing rule alongside the full name.
"""

import argparse
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

if __package__:
    from .lib import duckdb_batches, names
    from .lib.names import NameSplit, split_author_name
else:
    from lib import duckdb_batches, names
    from lib.names import NameSplit, split_author_name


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
    ("name_split_rule", pa.string()),
])
OPENALEX_COLUMNS = ["raw_author_name", "raw_orcid", "author_display_name", "author_orcid"]
SPLIT_SCHEMA = pa.schema([
    ("observation_id", pa.int64()),
    ("given", pa.string()),
    ("surname", pa.string()),
    ("name_split_rule", pa.string()),
])


def register_name_macros(db):
    """Normalize name whitespace and recognize valid ORCID strings."""
    db.execute("SET VARIABLE orcid_partitions = ?", [PARTITIONS])
    names.register_name_macros(db)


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


def split_openalex_name(full_name, citation_surnames):
    """Use a unique split consistent with a citation surname when one is available."""
    if not citation_surnames:
        return split_author_name(full_name)
    if len(citation_surnames) == 1:
        return split_author_name(full_name, known_family=citation_surnames[0])

    matches = set()
    for surname in citation_surnames:
        split = split_author_name(full_name, known_family=surname)
        if split.rule in {"ambiguous", "missing", "unsupported"}:
            return split
        if split.family is not None:
            matches.add(split)

    if len(matches) > 1:
        return NameSplit(None, None, "ambiguous")
    if matches:
        return matches.pop()
    return NameSplit(None, None, "family_mismatch")


def stage_name_splits(db, path, output_directory):
    """Stream one partition through the Python parser and save its split results."""
    with (
        db.sql("""
            WITH citation_surnames AS (
                SELECT digits, list(DISTINCT surname) AS surnames
                FROM observations
                WHERE name_source = 'citations' AND surname IS NOT NULL
                GROUP BY digits
            )
            SELECT o.observation_id, o.full_name, s.surnames
            FROM observations o LEFT JOIN citation_surnames s USING (digits)
            WHERE valid_checksum(o.digits) AND NOT o.orcid_disagreement
              AND (o.name_source = 'openalex_raw' OR
                   (o.name_source = 'openalex_profile' AND o.byline_compatible))
        """).to_arrow_reader(65_536) as reader,
        pq.ParquetWriter(path, SPLIT_SCHEMA, compression="zstd") as writer,
    ):
        for batch in reader:
            duckdb_batches.check_disk_space(output_directory)
            splits = [
                split_openalex_name(name, surnames)
                for name, surnames in zip(batch.column(1).to_pylist(), batch.column(2).to_pylist())
            ]
            writer.write_batch(pa.RecordBatch.from_arrays([
                batch.column(0),
                pa.array([split.given for split in splits], type=pa.string()),
                pa.array([split.family for split in splits], type=pa.string()),
                pa.array([split.rule for split in splits], type=pa.string()),
            ], schema=SPLIT_SCHEMA))


def write_combined_names(db, scratch, writer, output_directory):
    """Write distinct observations and recompute conflicts on structured fields."""
    written = orcids = conflicts = invalid = 0
    buckets = sorted(scratch.glob("bucket=*"))
    for index, bucket in enumerate(buckets, start=1):
        print(f"Resolving ORCID names in partition {index} of {len(buckets)}.", flush=True)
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
        [(expected, invalid_ids)] = db.execute("""
            SELECT countif(valid), count(DISTINCT digits) FILTER (WHERE NOT valid)
            FROM (SELECT digits, valid_checksum(digits) AS valid FROM observations)
        """).fetchall()
        invalid += invalid_ids

        # Keep just one partition of parse results on disk. The source rows
        # retain their full names even when the identity checks skip parsing.
        splits_path = bucket / "name_splits.parquet"
        stage_name_splits(db, splits_path, output_directory)
        db.execute("""
            CREATE TEMP TABLE resolved AS
            SELECT o.digits, coalesce(o.given, s.given) AS given,
                   coalesce(o.surname, s.surname) AS surname, o.full_name, o.name_source,
                   o.orcid_disagreement, o.byline_compatible, s.name_split_rule
            FROM observations o LEFT JOIN read_parquet(?) s USING (observation_id)
            WHERE valid_checksum(o.digits)
        """, [str(splits_path)])
        splits_path.unlink()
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
        bucket_rows = 0
        with db.sql("""
            SELECT formatted_orcid(digits) AS orcid, r.given, r.surname, s.name_conflict,
                   r.full_name, r.name_source, r.orcid_disagreement, r.byline_compatible,
                   r.name_split_rule
            FROM resolved r JOIN name_status s USING (digits)
        """).to_arrow_reader(65_536) as reader:
            for batch in reader:
                duckdb_batches.check_disk_space(output_directory)
                writer.write_batch(batch)
                bucket_rows += batch.num_rows
        if bucket_rows != expected:
            raise ValueError("Written name rows do not match the valid input observations")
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
            "name_split_rule": (
                "Result of split_author_name for eligible OpenAlex observations. "
                "Null for citation rows and observations excluded by OpenAlex identity checks."
            ),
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
