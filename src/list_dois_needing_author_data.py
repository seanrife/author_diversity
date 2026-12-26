"""Write one normalized DOI per work that needs better author metadata.

Run with poetry run python src/list_dois_needing_author_data.py.
Only the DOI and authors columns are read. Candidate DOIs are staged in
small Parquet partitions and deduplicated one partition at a time.
"""

import argparse
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq


DOI_SCHEMA = pa.schema([("doi", pa.string())])
PARTITIONS = 32

# Accept extra periods and whitespace around initials (for example, V .A.
# and C.J.. J.). Treat two adjacent uppercase letters as possible initials
# for retrieval, even though some are complete names written in uppercase.
CASED_LETTER = r"[\p{Lu}\p{Ll}\p{Lt}]\p{M}*"
INITIAL_SEPARATOR = r"[.\s\p{Z}\-‐‑–]+"
TRAILING_PERIODS = r"(?:[\s\p{Z}]*\.)*"
INITIALS = (
    rf"(?:{CASED_LETTER}(?:{INITIAL_SEPARATOR}{CASED_LETTER})*"
    rf"|(?:\p{{Lu}}\p{{M}}*){{2}}){TRAILING_PERIODS}"
)


def stage_candidates(db, source, scratch, batch_rows):
    """Classify batches and stage only the DOI for records needing enrichment."""
    db.execute("SET VARIABLE initials_pattern = ?", [INITIALS])
    db.execute(r"""
        CREATE TEMP MACRO nonblank(value) AS nullif(regexp_replace(
            value, '^[\s\p{Z}]+|[\s\p{Z}]+$', '', 'g'
        ), '');
        CREATE TEMP MACRO normalized_doi(value) AS nullif(
            trim(regexp_replace(lower(trim(value)), '^(https?://(dx\.)?doi\.org/|doi:)', '')),
            ''
        );
        CREATE TEMP MACRO name_text(value) AS CASE
            WHEN json_type(value) = 'VARCHAR' THEN nonblank(json_extract_string(value, '$'))
        END;
    """)
    counts = Counter()
    scanned = 0
    for batch in source.iter_batches(columns=["doi", "authors"], batch_size=batch_rows):
        db.register("citations_batch", batch)
        try:
            db.execute("""
                CREATE TEMP TABLE classified AS
                WITH parsed AS (
                    SELECT normalized_doi(doi) AS doi, nonblank(authors) AS raw,
                           try_cast(authors AS JSON) AS byline
                    FROM citations_batch
                ), names AS (
                    SELECT doi, raw, json_type(byline) AS byline_type,
                           list_transform(
                               json_transform(byline, '[{"given":"JSON","first":"JSON"}]'),
                               lambda author: coalesce(name_text(author.given), name_text(author.first))
                           ) AS given_names
                    FROM parsed
                )
                SELECT doi, CASE
                    WHEN raw IS NULL OR byline_type = 'NULL' OR len(given_names) = 0
                        THEN 'empty'
                    WHEN byline_type IS DISTINCT FROM 'ARRAY' THEN 'unreadable'
                    WHEN len(list_filter(given_names, lambda name:
                        name IS NULL OR regexp_full_match(name, getvariable('initials_pattern'))
                    )) > 0 THEN 'incomplete'
                    ELSE 'complete'
                END AS reason
                FROM names
            """)
        finally:
            db.unregister("citations_batch")
        for reason, rows in db.execute("""
            SELECT reason, count(*) FROM classified GROUP BY reason
        """).fetchall():
            counts[reason] += rows
        missing_doi = db.execute("""
            SELECT count(*) FROM classified WHERE reason <> 'complete' AND doi IS NULL
        """).fetchall()[0][0]
        counts["missing_doi"] += missing_doi
        staged, = db.execute(f"""
            COPY (
                SELECT doi, hash(doi) % {PARTITIONS} AS bucket
                FROM classified WHERE reason <> 'complete' AND doi IS NOT NULL
            ) TO $path (FORMAT PARQUET, COMPRESSION ZSTD, PARTITION_BY (bucket), APPEND)
        """, {"path": str(scratch)}).fetchall()[0]
        counts["staged"] += staged
        db.execute("DROP TABLE classified")
        scanned += batch.num_rows
        print(f"Scanned {scanned:,} of {source.metadata.num_rows:,} rows. "
              f"Found {counts['staged']:,} candidate DOI rows.", flush=True)
    if sum(counts[reason] for reason in ("empty", "unreadable", "incomplete", "complete")) != source.metadata.num_rows:
        raise ValueError("Classified row count differs from input")
    if counts["staged"] + counts["missing_doi"] != sum(
        counts[reason] for reason in ("empty", "unreadable", "incomplete")
    ):
        raise ValueError("Candidate row count differs from classification")
    return counts


def export_dois(source_path, output, *, batch_rows=1_000_000):
    """Export unique candidate DOIs and publish the validated file atomically."""
    if batch_rows < 1:
        raise ValueError("Batch size must be positive")
    if output.exists():
        raise FileExistsError(f"Output already exists at {output}")
    output.parent.mkdir(parents=True, exist_ok=True)
    with (pq.ParquetFile(source_path) as source,
          TemporaryDirectory(dir=output.parent) as directory,
          duckdb.connect() as db):
        for column in ("doi", "authors"):
            schema = source.schema_arrow
            if column not in schema.names or schema.field(column).type not in (pa.string(), pa.large_string()):
                raise ValueError(f"Expected a string {column} column")
        scratch = Path(directory) / "candidates"
        partial = Path(directory) / "dois.parquet"
        db.execute("SET threads = 4")
        db.execute("SET memory_limit = '4GB'")
        db.execute("SET temp_directory = ?", [str(Path(directory) / "spill")])
        db.execute("SET max_temp_directory_size = '1GB'")
        db.execute("SET preserve_insertion_order = false")
        db.execute("SET partitioned_write_flush_threshold = 32768")
        print(f"Scanning {source_path} for incomplete author data.", flush=True)
        counts = stage_candidates(db, source, scratch, batch_rows)

        unique = 0
        print("Deduplicating DOI partitions.", flush=True)
        with pq.ParquetWriter(partial, DOI_SCHEMA, compression="zstd") as writer:
            for bucket in sorted(scratch.glob("bucket=*")):
                files = [str(path) for path in bucket.glob("*.parquet")]
                with db.sql("SELECT DISTINCT doi FROM read_parquet(?)", params=[files]).to_arrow_reader(65_536) as reader:
                    for batch in reader:
                        writer.write_batch(batch)
                        unique += batch.num_rows
                for file in files:
                    Path(file).unlink()
        with pq.ParquetFile(partial) as result:
            if (result.metadata.num_rows != unique or unique > counts["staged"]
                    or not result.schema_arrow.equals(DOI_SCHEMA)):
                raise ValueError("Unexpected DOI output count or schema")
        output.hardlink_to(partial)
    print(f"Wrote {unique:,} unique DOIs to {output}. "
          f"Flagged {counts['empty']:,} empty, {counts['incomplete']:,} incomplete, "
          f"and {counts['unreadable']:,} unreadable bylines. "
          f"Skipped {counts['missing_doi']:,} flagged rows without a DOI.", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=Path("inputs/citations.parquet"))
    parser.add_argument("--output", type=Path, default=Path("outputs/dois_needing_author_data.parquet"))
    parser.add_argument("--batch-rows", type=int, default=1_000_000)
    args = parser.parse_args()
    export_dois(args.input, args.output, batch_rows=args.batch_rows)


if __name__ == "__main__":
    main()
