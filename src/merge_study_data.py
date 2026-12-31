"""Join citation, diversity, and OpenAlex field data into study_data.parquet.

Keep one row per citation input row after excluding the DOIs saved by the
author merge. Preserve the original DOI and use its normalized form for
matching. Missing enrichment stays null.
Set all four citation counts to zero when none are recorded for the DOI.
Count every position in a nonempty citation byline, including positions
without names. Fall back to the positions in authors.parquet for an empty
or unreadable byline and record which file supplied the count. Optionally
drop rows that still have a zero or missing author count after the fallback.

Stage only a range of DOI partitions at a time. With multiple workers,
each joins a separate partition and writes a temporary Parquet file.
The main process combines these into a single export in partition order.
"""

import argparse
from collections import deque
from concurrent.futures import ProcessPoolExecutor
import csv
from multiprocessing import get_context
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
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
    pa.field("author_count_source", pa.string()),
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


def inspect_author_exclusions(authors, author_schema):
    """Find and validate the author export's companion list when the run uses one."""
    metadata = pq.read_metadata(authors).metadata or {}
    run = metadata.get(b"author_exclusion_run")
    if run is None:
        if b"repeated_name_doi_filter" in (author_schema.metadata or {}):
            raise ValueError(f"{authors} used the repeated-name filter without saving the excluded DOIs. "
                             "Regenerate it with merge_authors.py.")
        return None, 0

    path = doi.author_exclusion_path(authors)
    if not path.is_file():
        raise FileNotFoundError(f"Missing excluded DOI list for {authors}: {path}")
    schema, rows = inspect_input(path, {"doi": (pa.string(),)})
    companion_run = (pq.read_metadata(path).metadata or {}).get(b"author_exclusion_run")
    if (schema.names != ["doi"] or companion_run != run
            or metadata.get(b"author_exclusion_rows") != str(rows).encode()):
        raise ValueError(f"Excluded DOI list does not match {authors}: {path}")
    return path, rows


def stage_source(db, source, destination, columns, *, keep_unkeyed=False,
                 condition="true", exclude_author_dois=False):
    """Partition a projected set of columns using the shared DOI normalization."""
    # Stage unmatched blank citation keys in one bucket so those rows survive
    # the left joins. Skip blank keys in lookup sources.
    print(f"Reading {source}.", flush=True)
    # A direct anti join builds a lookup from the small exclusion list. A
    # correlated NOT EXISTS on the normalized DOI can materialize citation
    # rows and group their DOI keys before testing for a match.
    exclusion_join = ""
    if exclude_author_dois:
        exclusion_join = "ANTI JOIN author_exclusions e ON e.doi = normalize_doi(source_row.doi)"
    [(written,)] = db.execute(f"""
        COPY (
            SELECT {columns}, normalize_doi(source_row.doi) AS doi_key,
                   doi_bucket(coalesce(doi_key, '')) AS bucket
            FROM read_parquet($source, hive_partitioning = false) AS source_row
            {exclusion_join}
            WHERE in_pass(bucket) AND (doi_key IS NOT NULL OR $keep_unkeyed)
                AND ({condition})
        ) TO $destination (FORMAT PARQUET, COMPRESSION ZSTD, PARTITION_BY (bucket))
    """, {"source": str(source), "destination": str(destination), "keep_unkeyed": keep_unkeyed}).fetchall()
    return written


def stage_author_counts(db, authors, citation_stage, destination):
    """Count merged author positions only for DOIs that may need a fallback."""
    print(f"Counting fallback author positions from {authors}.", flush=True)
    db.execute("""
        COPY (
            WITH needs_count AS (
                SELECT doi_key
                FROM read_parquet($citations, hive_partitioning = false)
                WHERE doi_key IS NOT NULL AND coalesce(citation_author_count, 0) = 0
            ), author_positions AS (
                SELECT normalize_doi(doi) AS doi_key
                FROM read_parquet($authors, hive_partitioning = false)
                WHERE in_pass(doi_bucket(doi_key))
            )
            SELECT doi_key, count(*) AS enriched_author_count, doi_bucket(doi_key) AS bucket
            FROM author_positions SEMI JOIN needs_count USING (doi_key)
            GROUP BY doi_key
        ) TO $destination (FORMAT PARQUET, COMPRESSION ZSTD, PARTITION_BY (bucket))
    """, {"authors": str(authors), "citations": str(citation_stage / "bucket=*" / "*.parquet"),
          "destination": str(destination)}).fetchall()


def create_lookups(db, diversity_files, field_files, author_count_files):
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

    if author_count_files:
        db.execute("""
            CREATE TEMP TABLE author_count_lookup AS
            SELECT doi_key, enriched_author_count FROM read_parquet(?, hive_partitioning = false)
        """, [author_count_files])
    else:
        db.execute("CREATE TEMP TABLE author_count_lookup (doi_key VARCHAR, enriched_author_count BIGINT)")


def write_bucket(db, writer, schema, citation_files, diversity_files, field_files,
                 author_count_files, disk_paths, *, drop_no_authors):
    """Write one bucket and return row counts before and after author filtering."""
    create_lookups(db, diversity_files, field_files, author_count_files)
    joined = 0
    written = 0
    # Preserve all-null rows for repeated DOIs that have recorded counts on
    # another row. An unkeyed row can only use its own citation counts.
    with db.sql("""
        WITH recorded_counts AS (
            SELECT DISTINCT doi_key FROM read_parquet(?, hive_partitioning = false)
            WHERE doi_key IS NOT NULL
              AND coalesce(supporting, contradicting, mentioning, total) IS NOT NULL
        ), citations AS (
            SELECT c.*, (
                coalesce(c.supporting, c.contradicting, c.mentioning, c.total) IS NULL
                AND r.doi_key IS NULL
            ) AS zero_citation_counts
            FROM read_parquet(?, hive_partitioning = false) c
            LEFT JOIN recorded_counts r USING (doi_key)
        )
        SELECT c.* EXCLUDE (doi_key, citation_author_count, zero_citation_counts) REPLACE (
                   CASE WHEN zero_citation_counts THEN 0 ELSE c.supporting END AS supporting,
                   CASE WHEN zero_citation_counts THEN 0 ELSE c.contradicting END AS contradicting,
                   CASE WHEN zero_citation_counts THEN 0 ELSE c.mentioning END AS mentioning,
                   CASE WHEN zero_citation_counts THEN 0 ELSE c.total END AS total
               ),
               d.gender_blau, d.ethnicity_blau, f.field_name, f.domain_name,
               coalesce(nullif(c.citation_author_count, 0), a.enriched_author_count,
                        c.citation_author_count) AS author_count,
               CASE WHEN c.citation_author_count > 0 THEN 'citations'
                    WHEN a.enriched_author_count IS NOT NULL THEN 'authors'
                    WHEN c.citation_author_count = 0 THEN 'citations'
               END AS author_count_source
        FROM citations c
        LEFT JOIN diversity_lookup d USING (doi_key)
        LEFT JOIN field_lookup f USING (doi_key)
        LEFT JOIN author_count_lookup a USING (doi_key)
    """, params=[citation_files, citation_files]).to_arrow_reader(65_536) as reader:
        for batch in reader:
            duckdb_batches.check_disk_space(*disk_paths)
            # Count every joined row first so filtering cannot hide a join error.
            joined += batch.num_rows
            if drop_no_authors:
                has_authors = pc.greater(batch.column("author_count"), 0)
                batch = batch.filter(has_authors, null_selection_behavior="drop")
                if batch.num_rows == 0:
                    continue
            if not batch.schema.equals(schema):
                batch = batch.cast(schema)
            writer.write_batch(batch)
            written += batch.num_rows
    db.execute("DROP TABLE diversity_lookup")
    db.execute("DROP TABLE field_lookup")
    db.execute("DROP TABLE author_count_lookup")
    return joined, written


def write_staged_bucket(db, writer, schema, bucket, stages, disk_paths, *, drop_no_authors):
    """Join one DOI partition and release its staged inputs."""
    file_groups = [
        sorted(str(path) for path in (folder / bucket.name).glob("*.parquet"))
        for folder in stages
    ]
    counts = write_bucket(db, writer, schema, *file_groups, disk_paths, drop_no_authors=drop_no_authors)
    for files in file_groups:
        for path in files:
            Path(path).unlink()
    return counts


def write_partition_file(bucket, stages, part, schema, dictionary, disk_paths, memory_limit, threads, *,
                         drop_no_authors):
    """Join and write one partition with an independent DuckDB connection."""
    with TemporaryDirectory(dir=part.parent) as directory, duckdb.connect() as db:
        duckdb_batches.configure_connection(db, Path(directory), memory_limit, threads)
        db.register("field_dictionary", dictionary)
        duckdb_batches.check_disk_space(*disk_paths)
        with pq.ParquetWriter(part, schema, compression="snappy") as writer:
            return write_staged_bucket(db, writer, schema, bucket, stages, disk_paths,
                                       drop_no_authors=drop_no_authors)


def write_parallel_pass(buckets, stages, scratch, writer, schema, dictionary, disk_paths, *,
                        workers, memory_limit, threads, drop_no_authors):
    """Combine parts in partition order with at most one queued part per worker."""
    joined = 0
    written = 0
    pending = deque()

    def collect(part, future):
        nonlocal joined, written
        part_joined, part_written = future.result()
        with pq.ParquetFile(part) as source:
            if (source.metadata.num_rows != part_written
                    or not source.schema_arrow.equals(schema, check_metadata=True)):
                raise ValueError(f"Unexpected merged output schema or row count in {part.name}")
            for batch in source.iter_batches(batch_size=65_536, use_threads=False):
                duckdb_batches.check_disk_space(*disk_paths)
                writer.write_batch(batch)
        part.unlink()
        joined += part_joined
        written += part_written

    # Close the workers before the caller cleans up this pass, including
    # when one of the joins rejects duplicate or conflicting data.
    with ProcessPoolExecutor(max_workers=workers, mp_context=get_context("spawn")) as pool:
        for bucket in buckets:
            if len(pending) == workers:
                collect(*pending.popleft())
            part = scratch / f"{bucket.name}.parquet"
            future = pool.submit(write_partition_file, bucket, stages, part, schema, dictionary,
                                 disk_paths, memory_limit, threads, drop_no_authors=drop_no_authors)
            pending.append((part, future))
        while pending:
            collect(*pending.popleft())
    return joined, written


def merge_study_data(citations, diversity, fields, field_dictionary, output, *,
                     authors=Path("outputs/authors.parquet"),
                     partitions=128, partitions_per_pass=32, memory_limit="4GB",
                     threads=4, scratch_dir=None, workers=1, drop_no_authors=False):
    """Write a validated output without overwriting inputs or a previous export."""
    if min(partitions, partitions_per_pass, threads, workers) < 1:
        raise ValueError("Partition counts, threads, and workers must be positive")
    if output.exists():
        raise FileExistsError(f"Output already exists at {output}")
    text_types = (pa.string(), pa.large_string())
    citation_schema, citation_rows = inspect_input(citations, {
        "doi": text_types, "authors": text_types,
        "supporting": (pa.int64(),), "contradicting": (pa.int64(),),
        "mentioning": (pa.int64(),), "total": (pa.int64(),),
    })
    author_schema, author_rows = inspect_input(authors, {"doi": text_types, "author_position": (pa.int64(),)})
    exclusions, exclusion_rows = inspect_author_exclusions(authors, author_schema)
    diversity_schema, diversity_rows = inspect_input(diversity, {
        "doi": text_types, "gender_blau": (pa.float64(),), "ethnicity_blau": (pa.float64(),),
    })
    if "author_position" in diversity_schema.names:
        raise ValueError("Expected DOI-level diversity data. Regenerate with compute_diversity.py.")
    fields_schema, field_rows = inspect_input(fields, {"doi": text_types, "field_id": (pa.int32(),)})
    reserved = {"doi_key", "bucket", "citation_author_count", "zero_citation_counts",
                *(field.name for field in ADDED_FIELDS)}
    if collision := reserved.intersection(citation_schema.names):
        raise ValueError(f"Citation columns conflict with merge columns: {', '.join(sorted(collision))}")
    dictionary = read_field_dictionary(field_dictionary)

    metadata = dict(citation_schema.metadata or {})
    metadata.update({
        "citations_input": str(citations), "citations_rows": str(citation_rows),
        "authors_input": str(authors), "authors_rows": str(author_rows),
        "diversity_input": str(diversity), "diversity_rows": str(diversity_rows),
        "fields_input": str(fields), "fields_rows": str(field_rows),
        "field_dictionary": str(field_dictionary),
        "row_grain": "One row per input citation row",
        "doi_match": "Normalized DOI for matching; original citation DOI in output",
        "citation_count_rule": (
            "Set all four counts to zero when every count is null for the normalized DOI. "
            "Check only the current row if the DOI is missing."
        ),
        "author_count_rule": (
            "Nonempty citation byline length, else count positions in authors input. "
            "Without a match, use zero for an empty array and null for missing or unreadable bylines."
        ),
        "author_filter": "author_count > 0" if drop_no_authors else "No author-count filter",
    })
    if exclusions is not None:
        metadata.update({"author_exclusions_input": str(exclusions), "author_exclusions_rows": str(exclusion_rows)})
    if snapshot := (fields_schema.metadata or {}).get(b"openalex_snapshot_date"):
        metadata["openalex_snapshot_date"] = snapshot
    schema = pa.schema([*citation_schema, *ADDED_FIELDS], metadata=metadata)

    output.parent.mkdir(parents=True, exist_ok=True)
    scratch_parent = scratch_dir or output.parent
    scratch_parent.mkdir(parents=True, exist_ok=True)
    disk_paths = (output.parent, scratch_parent)
    duckdb_batches.check_disk_space(*disk_paths)
    joined = 0
    written = 0
    excluded = 0
    with TemporaryDirectory(dir=output.parent) as publishing:
        partial = Path(publishing) / output.name
        with pq.ParquetWriter(partial, schema, compression="zstd") as writer:
            for first in range(0, partitions if citation_rows else 0, partitions_per_pass):
                end = min(first + partitions_per_pass, partitions)
                print(f"Staging DOI partitions {first + 1}–{end} of {partitions}.", flush=True)
                with TemporaryDirectory(dir=scratch_parent) as directory:
                    scratch = Path(directory)
                    citation_stage = scratch / "citations"
                    diversity_stage = scratch / "diversity"
                    field_stage = scratch / "fields"
                    author_count_stage = scratch / "author_counts"
                    stages = (citation_stage, diversity_stage, field_stage, author_count_stage)
                    with duckdb.connect() as db:
                        duckdb_batches.configure_pass(db, scratch, first, end, memory_limit, threads)
                        doi.register_doi_macros(db, partitions)
                        if exclusion_rows:
                            db.read_parquet(str(exclusions), hive_partitioning=False).create_view("author_exclusions")
                            if first == 0:
                                # Reconcile the source grain separately. An
                                # excluded DOI may have multiple citation rows.
                                [(excluded,)] = db.execute("""
                                    SELECT count(*)
                                    FROM read_parquet(?, hive_partitioning = false) c
                                    SEMI JOIN author_exclusions e ON normalize_doi(c.doi) = e.doi
                                """, [str(citations)]).fetchall()
                        # Non-array JSON has no byline length. An empty array
                        # has length zero and remains distinguishable from it.
                        db.execute("""
                            CREATE TEMP MACRO byline_length(byline) AS CASE
                                WHEN json_type(try_cast(byline AS JSON)) = 'ARRAY'
                                THEN json_array_length(try_cast(byline AS JSON))::BIGINT
                            END
                        """)
                        duckdb_batches.check_disk_space(*disk_paths)
                        staged = stage_source(db, citations, citation_stage,
                                              "source_row.*, byline_length(authors) AS citation_author_count",
                                              keep_unkeyed=True, exclude_author_dois=bool(exclusion_rows))
                        if not staged:
                            continue
                        duckdb_batches.check_disk_space(*disk_paths)
                        stage_source(db, diversity, diversity_stage, "gender_blau, ethnicity_blau")
                        duckdb_batches.check_disk_space(*disk_paths)
                        stage_source(db, fields, field_stage, "field_id", condition="field_id IS NOT NULL")
                        duckdb_batches.check_disk_space(*disk_paths)
                        stage_author_counts(db, authors, citation_stage, author_count_stage)
                        buckets = sorted(citation_stage.glob("bucket=*"))
                        active_workers = min(workers, len(buckets))
                        if active_workers <= 1:
                            db.register("field_dictionary", dictionary)
                            pass_joined = 0
                            pass_written = 0
                            for bucket in buckets:
                                bucket_joined, bucket_written = write_staged_bucket(
                                    db, writer, schema, bucket, stages, disk_paths, drop_no_authors=drop_no_authors
                                )
                                pass_joined += bucket_joined
                                pass_written += bucket_written
                        else:
                            [(memory_bytes,)] = db.execute(
                                "SELECT try(parse_formatted_bytes(?))", [memory_limit]
                            ).fetchall()
                    if active_workers > 1:
                        # Release the staging connection before sharing its
                        # DuckDB memory and threads among the workers.
                        worker_memory = memory_limit if memory_bytes is None else f"{memory_bytes // active_workers}B"
                        worker_threads = max(1, threads // active_workers)
                        print(f"Joining {len(buckets):,} partitions with {active_workers} workers.", flush=True)
                        pass_joined, pass_written = write_parallel_pass(
                            buckets, stages, scratch, writer, schema, dictionary, disk_paths,
                            workers=active_workers, memory_limit=worker_memory, threads=worker_threads,
                            drop_no_authors=drop_no_authors,
                        )
                    if pass_joined != staged:
                        raise ValueError("DOI joins changed the number of citation rows in the pass")
                    joined += pass_joined
                    written += pass_written
                print(f"Processed {joined:,} of {citation_rows - excluded:,} eligible citation rows "
                      f"and wrote {written:,}.", flush=True)
        with pq.ParquetFile(partial) as result:
            if (joined + excluded != citation_rows or result.metadata.num_rows != written
                    or not result.schema_arrow.equals(schema, check_metadata=True)):
                raise ValueError("Merged Parquet rows or schema do not match expectations")
        output.hardlink_to(partial)
    if exclusions is not None:
        print(f"Dropped {excluded:,} citation rows listed in {exclusions}.", flush=True)
    if drop_no_authors:
        print(f"Dropped {joined - written:,} citation rows with no author positions.", flush=True)
    print(f"Wrote {written:,} citation rows to {output}.", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--citations", type=Path, default=Path("inputs/citations.parquet"))
    parser.add_argument("--authors", type=Path, default=Path("outputs/authors.parquet"),
                        help="Merged author positions for fallback counts and the companion DOI exclusion list")
    parser.add_argument("--drop-no-authors", action="store_true",
                        help="Discard rows with a zero or missing author count after checking both byline sources")
    parser.add_argument("--diversity", type=Path, default=Path("outputs/diversity.parquet"))
    parser.add_argument("--fields", type=Path, default=Path("outputs/doi_openalex_fields.parquet"))
    parser.add_argument("--field-dictionary", type=Path, default=Path("inputs/openalex_fields.csv"))
    parser.add_argument("--output", type=Path, default=Path("outputs/study_data.parquet"))
    parser.add_argument("--partitions", type=int, default=128)
    parser.add_argument("--partitions-per-pass", type=int, default=32,
                        help="Lower this to stage less data per scan")
    parser.add_argument("--workers", type=int, default=1,
                        help="DOI partitions joined concurrently (default 1)")
    parser.add_argument("--memory-limit", default="4GB",
                        help="DuckDB buffer limit for staging, divided among active workers")
    parser.add_argument("--threads", type=int, default=4,
                        help="DuckDB threads for staging, divided among active workers with at least one each")
    parser.add_argument("--scratch-dir", type=Path)
    merge_study_data(**vars(parser.parse_args()))


if __name__ == "__main__":
    main()
