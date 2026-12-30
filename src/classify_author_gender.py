"""Estimate author gender associations from given names with nomquamgender.

Run with poetry run python src/classify_author_gender.py after installing
nomquamgender 0.1.4 in the project environment. This script reads the merged
authors file and writes one row per position where name_complete is true
and classification_blocked is false. Older inputs use the conflict flag.
Null flags are ineligible.

The default uses one process. Multiple workers can score contiguous
groups of Parquet row groups, then combine them in input order.

The estimates use name associations from the package's bundled reference
data. They do not measure gender identity. The package transliterates and
lowercases the supplied given name, tries the entire value (which may
include middle names), and falls back to its first word when necessary.
Family names are not used.

Output fields
    doi, author_position
        Join keys copied from the input. Positions are one-based.
    gender_estimate
        "gf" for gendered female, "gm" for gendered male, or null when
        the score is unavailable or too close to 0.5.
    p_gendered_female
        The package's p(gf) name-association score, or null when missing.
        This is not a calibrated confidence score for an individual.
    name_used
        The normalized name matched in the reference data, or null when
        no estimate is available.
    reference_sources, reference_count
        Number of reference sources with data on the matched name and
        number of empirical observations contributed by those sources.
        Some sources supply estimates without counts. A zero count can
        therefore coexist with a score. No match yields zero for both.
"""

import argparse
from collections import Counter, deque
from concurrent.futures import ProcessPoolExecutor
from functools import lru_cache
from importlib.metadata import version
from math import isnan
from multiprocessing import get_context
from pathlib import Path
from tempfile import TemporaryDirectory

import nomquamgender as nqg
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

if __package__:
    from .lib.duckdb_batches import check_disk_space
else:
    from lib.duckdb_batches import check_disk_space


INPUT_SCHEMA = pa.schema([
    ("doi", pa.string()),
    ("author_position", pa.int64()),
    ("given", pa.string()),
    ("name_complete", pa.bool_()),
])
ESTIMATE_SCHEMA = pa.schema([
    ("gender_estimate", pa.string()),
    ("p_gendered_female", pa.float64()),
    ("name_used", pa.string()),
    ("reference_sources", pa.int64()),
    ("reference_count", pa.int64()),
])


def estimate_name(model, given, threshold):
    """Annotate once and apply the package's documented uncertainty rule."""
    _, used, sources, count, score = model.annotate(given)[0]
    if isnan(score):
        return None, None, None, sources, count
    if not 0 <= score <= 1:
        raise ValueError(f"Unexpected nomquamgender score {score}")

    # The smaller of p(gf) and 1 - p(gf) measures how far the dominant
    # association is from certainty. Keep the score even when we abstain.
    label = None
    if score <= threshold:
        label = "gm"
    elif score >= 1 - threshold:
        label = "gf"
    return label, score, used, sources, count


def classify_batch(eligible, estimate, schema):
    """Look up each distinct given name and expand back to the original rows."""
    given = eligible.column("given")
    if (
        given.null_count
        or pc.any(pc.equal(pc.utf8_trim_whitespace(given), "")).as_py()
        or eligible.column("doi").null_count
        or eligible.column("author_position").null_count
        or pc.any(pc.less(eligible.column("author_position"), 1)).as_py()
    ):
        raise ValueError("Eligible author row has a missing name or invalid key")

    # Dictionary encoding keeps the row-to-name mapping while letting us
    # look up repeated names only once per batch. The cache spans batches.
    names = pc.dictionary_encode(given)
    annotations = [estimate(name) for name in names.dictionary.to_pylist()]
    columns = [eligible.column("doi"), eligible.column("author_position")]
    for index, field in enumerate(ESTIMATE_SCHEMA):
        values = pa.array([annotation[index] for annotation in annotations], type=field.type)
        columns.append(pc.take(values, names.indices))
    return pa.RecordBatch.from_arrays(columns, schema=schema)


def make_estimator(max_uncertainty):
    """Load the reference model and cache estimates across batches."""
    model = nqg.NBGC()

    @lru_cache(maxsize=100_000)
    def estimate(given):
        return estimate_name(model, given, max_uncertainty)

    return estimate


@lru_cache(maxsize=1)
def worker_estimator(max_uncertainty):
    """Reuse the reference model and name cache for every part in this worker."""
    return make_estimator(max_uncertainty)


def write_classified_batches(batches, writer, estimate, schema, conflict_column,
                             disk_path, *, total_rows=None):
    """Filter and score a stream of author rows with the same rule in both modes."""
    counts = Counter()
    for batch_number, batch in enumerate(batches, start=1):
        counts["scanned"] += batch.num_rows
        mask = pc.and_(batch.column("name_complete"), pc.invert(batch.column(conflict_column)))
        eligible = batch.filter(mask, null_selection_behavior="drop")
        counts["eligible"] += eligible.num_rows
        if eligible.num_rows:
            check_disk_space(disk_path)
            result = classify_batch(eligible, estimate, schema)
            writer.write_batch(result)
            counts.update({
                pair["values"]: pair["counts"]
                for pair in pc.value_counts(result.column("gender_estimate")).to_pylist()
            })
            counts["no_reference"] += result.column("p_gendered_female").null_count
        if total_rows is not None and (batch_number == 1 or batch_number % 20 == 0):
            print(f"Scanned {counts['scanned']:,} of {total_rows:,} rows. "
                  f"Processed {counts['eligible']:,} eligible positions.", flush=True)
    return counts


def group_row_groups(source, target_rows):
    """Yield disjoint, contiguous row-group ranges near the target part size."""
    start = rows = 0
    for index in range(source.num_row_groups):
        rows += source.metadata.row_group(index).num_rows
        if rows >= target_rows:
            yield range(start, index + 1), rows
            start = index + 1
            rows = 0
    if start < source.num_row_groups:
        yield range(start, source.num_row_groups), rows


def write_gender_part(authors, part, row_groups, columns, conflict_column, schema,
                      batch_rows, max_uncertainty):
    """Write one ordered part with a separate reader and a worker-local cache."""
    check_disk_space(part.parent)
    with (
        pq.ParquetFile(authors) as source,
        pq.ParquetWriter(part, schema, compression="snappy") as writer,
    ):
        batches = source.iter_batches(batch_size=batch_rows, row_groups=list(row_groups),
                                      columns=columns, use_threads=False)
        return write_classified_batches(batches, writer, worker_estimator(max_uncertainty),
                                        schema, conflict_column, part.parent)


def write_parallel_gender(authors, directory, writer, schema, input_schema, conflict_column,
                          groups, input_rows, batch_rows, max_uncertainty, workers):
    """Stream worker results in source order, with at most one queued part per worker."""
    counts = Counter()
    pending = deque()

    def collect(part, expected_rows, future):
        part_counts = future.result()
        with pq.ParquetFile(part) as source:
            if (
                expected_rows != part_counts["scanned"]
                or source.metadata.num_rows != part_counts["eligible"]
                or not source.schema_arrow.equals(schema, check_metadata=True)
            ):
                raise ValueError(f"Unexpected gender classification output in {part.name}")
            for batch in source.iter_batches(batch_size=batch_rows):
                check_disk_space(directory)
                writer.write_batch(batch)
        part.unlink()
        counts.update(part_counts)
        print(f"Scanned {counts['scanned']:,} of {input_rows:,} rows. "
              f"Processed {counts['eligible']:,} eligible positions.", flush=True)

    # Each worker opens its own reader and model. The pool closes before
    # the caller cleans up the temporary directory, including on failure.
    with ProcessPoolExecutor(max_workers=workers, mp_context=get_context("spawn")) as pool:
        for index, (row_groups, expected_rows) in enumerate(groups):
            if len(pending) == workers:
                collect(*pending.popleft())
            part = directory / f"part-{index}.parquet"
            future = pool.submit(write_gender_part, authors, part, row_groups, input_schema.names,
                                 conflict_column, schema, batch_rows, max_uncertainty)
            pending.append((part, expected_rows, future))
        while pending:
            collect(*pending.popleft())
    return counts


def classify_authors(authors, output, *, batch_rows=250_000, max_uncertainty=0.1, workers=1):
    """Stream eligible positions to a verified Parquet file, preserving input keys."""
    if batch_rows < 1:
        raise ValueError("Batch size must be positive")
    if workers < 1:
        raise ValueError("Worker count must be positive")
    if not 0 <= max_uncertainty <= 0.49:
        raise ValueError("Maximum uncertainty must be between 0 and 0.49")
    if output.exists():
        raise FileExistsError(f"Output already exists at {output}")

    output.parent.mkdir(parents=True, exist_ok=True)
    check_disk_space(output.parent)
    with (
        pq.ParquetFile(authors) as source,
        TemporaryDirectory(dir=output.parent) as directory,
    ):
        # Older merged files only have the original, stricter conflict flag.
        conflict_column = (
            "classification_blocked" if "classification_blocked" in source.schema_arrow.names else "conflict"
        )
        input_schema = INPUT_SCHEMA.append(pa.field(conflict_column, pa.bool_()))
        for field in input_schema:
            if field.name not in source.schema_arrow.names:
                raise ValueError(f"Missing required column {field.name} in {authors}")
            if source.schema_arrow.field(field.name).type != field.type:
                raise ValueError(f"Expected {field.type} for {field.name} in {authors}")
        schema = pa.schema(
            [INPUT_SCHEMA.field("doi"), INPUT_SCHEMA.field("author_position"), *ESTIMATE_SCHEMA],
            metadata={
                "authors_input": str(authors),
                "authors_rows": str(source.metadata.num_rows),
                "eligibility": f"name_complete = true AND {conflict_column} = false",
                "model": "nomquamgender.NBGC with bundled reference data",
                "nomquamgender_version": version("nomquamgender"),
                "model_input": "given",
                "max_uncertainty": str(max_uncertainty),
                "classification_rule": (
                    "gm if p(gf) <= max_uncertainty, gf if p(gf) >= 1 - max_uncertainty, "
                    "otherwise null; unavailable scores are also null"
                ),
            },
        )
        directory = Path(directory)
        input_rows = source.metadata.num_rows
        groups = []
        if workers > 1:
            # Group several batches per job to limit startup and Parquet
            # overhead. Use smaller groups on small files to share the work.
            rows_per_worker = max(1, (input_rows + workers - 1) // workers)
            groups = list(group_row_groups(source, min(4 * batch_rows, rows_per_worker)))
        active_workers = min(workers, len(groups))
        partial = directory / "gender.parquet"
        with pq.ParquetWriter(partial, schema, compression="zstd") as writer:
            if active_workers > 1:
                print(f"Classifying {len(groups):,} row-group ranges with {active_workers} workers.", flush=True)
                counts = write_parallel_gender(
                    authors, directory, writer, schema, input_schema, conflict_column, groups,
                    input_rows, batch_rows, max_uncertainty, active_workers
                )
            else:
                batches = source.iter_batches(batch_size=batch_rows, columns=input_schema.names)
                counts = write_classified_batches(batches, writer, make_estimator(max_uncertainty), schema,
                                                  conflict_column, directory, total_rows=input_rows)
        eligible_rows = counts["eligible"]
        with pq.ParquetFile(partial) as result:
            if (
                counts["scanned"] != input_rows
                or result.metadata.num_rows != eligible_rows
                or counts["gf"] + counts["gm"] + counts[None] != eligible_rows
                or not result.schema_arrow.equals(schema, check_metadata=True)
            ):
                raise ValueError("Author gender output schema or row counts do not reconcile")
        output.hardlink_to(partial)
    print(f"Wrote {eligible_rows:,} positions to {output}. "
          f"{counts['gf']:,} gf, {counts['gm']:,} gm, "
          f"{counts[None] - counts['no_reference']:,} below the required association strength, "
          f"and {counts['no_reference']:,} without a reference score. "
          f"Skipped {input_rows - eligible_rows:,} ineligible positions.", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--authors", type=Path, default=Path("outputs/authors.parquet"))
    parser.add_argument("--output", type=Path, default=Path("outputs/author_gender.parquet"))
    parser.add_argument("--batch-rows", type=int, default=250_000,
                        help="Maximum number of input rows read per batch")
    parser.add_argument("--workers", type=int, default=1,
                        help="Processes for classifying separate row groups (default 1)")
    parser.add_argument("--max-uncertainty", type=float, default=0.1,
                        help="Maximum allowed min(p(gf), 1 - p(gf)); default 0.1")
    args = parser.parse_args()
    classify_authors(**vars(args))


if __name__ == "__main__":
    main()
