"""Estimate author gender associations from given names with nomquamgender.

Run with poetry run python src/classify_author_gender.py after installing
nomquamgender 0.1.4 in the project environment. This script reads the merged
authors file and writes one row per position where name_complete is true
and classification_blocked is false. Older inputs use the conflict flag.
Null flags are ineligible.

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
from collections import Counter
from functools import lru_cache
from importlib.metadata import version
from math import isnan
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


def classify_authors(authors, output, *, batch_rows=250_000, max_uncertainty=0.1):
    """Stream eligible positions to a verified Parquet file, preserving input keys."""
    if batch_rows < 1:
        raise ValueError("Batch size must be positive")
    if not 0 <= max_uncertainty <= 0.49:
        raise ValueError("Maximum uncertainty must be between 0 and 0.49")
    if output.exists():
        raise FileExistsError(f"Output already exists at {output}")

    model = nqg.NBGC()

    @lru_cache(maxsize=100_000)
    def estimate(given):
        return estimate_name(model, given, max_uncertainty)

    output.parent.mkdir(parents=True, exist_ok=True)
    check_disk_space(output.parent)
    counts = Counter()
    scanned = eligible_rows = 0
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
        partial = Path(directory) / output.name
        with pq.ParquetWriter(partial, schema, compression="zstd") as writer:
            for batch_number, batch in enumerate(
                source.iter_batches(batch_size=batch_rows, columns=input_schema.names), start=1
            ):
                scanned += batch.num_rows
                mask = pc.and_(batch.column("name_complete"), pc.invert(batch.column(conflict_column)))
                eligible = batch.filter(mask, null_selection_behavior="drop")
                eligible_rows += eligible.num_rows
                if eligible.num_rows:
                    check_disk_space(output.parent)
                    result = classify_batch(eligible, estimate, schema)
                    writer.write_batch(result)
                    counts.update({
                        pair["values"]: pair["counts"]
                        for pair in pc.value_counts(result.column("gender_estimate")).to_pylist()
                    })
                    counts["no_reference"] += result.column("p_gendered_female").null_count
                if batch_number == 1 or batch_number % 20 == 0:
                    print(f"Scanned {scanned:,} of {source.metadata.num_rows:,} rows. "
                          f"Processed {eligible_rows:,} eligible positions.", flush=True)

        with pq.ParquetFile(partial) as result:
            if (
                scanned != source.metadata.num_rows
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
          f"Skipped {scanned - eligible_rows:,} ineligible positions.", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--authors", type=Path, default=Path("outputs/authors.parquet"))
    parser.add_argument("--output", type=Path, default=Path("outputs/author_gender.parquet"))
    parser.add_argument("--batch-rows", type=int, default=250_000,
                        help="Maximum number of input rows read per batch")
    parser.add_argument("--max-uncertainty", type=float, default=0.1,
                        help="Maximum allowed min(p(gf), 1 - p(gf)); default 0.1")
    args = parser.parse_args()
    classify_authors(**vars(args))


if __name__ == "__main__":
    main()
