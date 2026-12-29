"""Write name-based ethnicity estimates for eligible author positions.

Use Ethnicolr 2.1.1's Wikipedia/Wikidata full-name estimator. Pass the
given and family fields as stored, including middle names in given.
Ethnicolr performs its own name normalization and may abstain, for example
when it encounters an unsupported script. The estimates describe name
patterns in the reference population. They do not establish an author's
ethnicity, ancestry, or identity.

Eligible positions have complete names and classification_blocked is
false. Older inputs use the conflict flag. Null flags are ineligible.

Reuse the prediction or abstention for an exact given and family name pair
throughout the run while it remains in the bounded in-memory cache.

The first inference may download the package-pinned model weights.
ETHNICOLR_MODEL_DIR can point to an existing local mirror of the weights.
"""

import argparse
from collections import OrderedDict
from importlib.metadata import version
import json
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

if __package__:
    from .lib.duckdb_batches import check_disk_space
else:
    from lib.duckdb_batches import check_disk_space


# Preserve the model's own labels. These groupings combine several kinds
# of name associations, including geographic and religious associations.
LABELS = (
    "Asian,GreaterEastAsian,EastAsian",
    "Asian,GreaterEastAsian,Japanese",
    "Asian,IndianSubContinent",
    "GreaterAfrican,Africans",
    "GreaterAfrican,Muslim",
    "GreaterEuropean,British",
    "GreaterEuropean,EastEuropean",
    "GreaterEuropean,Jewish",
    "GreaterEuropean,WestEuropean,French",
    "GreaterEuropean,WestEuropean,Germanic",
    "GreaterEuropean,WestEuropean,Hispanic",
    "GreaterEuropean,WestEuropean,Italian",
    "GreaterEuropean,WestEuropean,Nordic",
)
INPUT_SCHEMA = pa.schema([
    ("doi", pa.string()),
    ("author_position", pa.int64()),
    ("given", pa.string()),
    ("family", pa.string()),
    ("name_complete", pa.bool_()),
])
RESULT_FIELDS = (
    ("predicted_label", "ethnicity_estimate", pa.string()),
    ("predicted_probability", "predicted_probability", pa.float32()),
    ("scored", "scored", pa.bool_()),
    ("script_supported", "script_supported", pa.bool_()),
    ("abstained", "abstained", pa.bool_()),
    ("abstention_reason", "abstention_reason", pa.string()),
)
MODEL_METADATA = ("model_id", "model_revision", "reference_population", "calibration_status")
DEFAULT_CACHE_SIZE = 500_000


def predict_names(names, predict, result_fields):
    """Score uncached names and convert the results to the output types."""
    estimates = predict(names, "family", "given")
    if not estimates.index.equals(names.index):
        raise ValueError("Ethnicolr did not preserve the input name index")
    unexpected = set(estimates["predicted_label"].dropna().unique()) - set(LABELS)
    if unexpected or not set(LABELS).issubset(estimates.columns):
        raise ValueError("Unexpected categories from the Ethnicolr full-name model")

    # Arrow applies the same float precision and missing-value conversion
    # to every result before it can enter the cache.
    columns = [
        pa.Array.from_pandas(estimates[source], type=data_type).to_pylist()
        for source, _, data_type in result_fields
    ]
    metadata = {}
    for key in MODEL_METADATA:
        values = estimates[key].dropna().unique()
        if len(values) > 1:
            raise ValueError(f"Multiple values for model metadata field {key}")
        if len(values):
            metadata[key] = str(values[0])
    return zip(*columns, strict=True), metadata


def classify_batch(batch, predict, result_fields, schema, cache, cache_size):
    """Predict cache misses in one call and restore the original author rows."""
    names = batch.select(["given", "family"]).to_pandas()
    unique = names.drop_duplicates(ignore_index=True)
    pairs = list(unique.itertuples(index=False, name=None))
    results = [cache.get(pair) for pair in pairs]
    missing = [i for i, result in enumerate(results) if result is None]
    metadata = None
    if missing:
        uncached = unique.iloc[missing].reset_index(drop=True)
        predictions, metadata = predict_names(uncached, predict, result_fields)
        for i, prediction in zip(missing, predictions, strict=True):
            results[i] = prediction

    # Keep the most recently used pairs across batches. The current batch
    # has its own results, so eviction cannot change its output.
    if cache_size:
        for pair, result in zip(pairs, results, strict=True):
            cache[pair] = result
            cache.move_to_end(pair)
            if len(cache) > cache_size:
                cache.popitem(last=False)

    # Name pairs are used for prediction. Keep each original DOI and position.
    name_rows = {pair: i for i, pair in enumerate(pairs)}
    indices = pa.array(
        [name_rows[pair] for pair in names.itertuples(index=False, name=None)],
        type=pa.int32(),
    )
    columns = [batch.column("doi"), batch.column("author_position")]
    for i, (_, _, data_type) in enumerate(result_fields):
        values = pa.array([result[i] for result in results], type=data_type)
        columns.append(pc.take(values, indices))
    output = pa.RecordBatch.from_arrays(columns, schema=schema)
    return output, metadata, len(pairs) - len(missing), len(missing)


def classify_authors(authors, output, *, batch_rows=16_384, all_probabilities=False,
                     cache_size=DEFAULT_CACHE_SIZE):
    """Stream one row per eligible position to a validated Parquet export."""
    from ethnicolr import estimate_wikipedia_full_name

    if batch_rows < 1:
        raise ValueError("Batch size must be positive")
    if cache_size < 0:
        raise ValueError("Cache size must be nonnegative")
    if output.exists():
        raise FileExistsError(f"Output already exists at {output}")
    result_fields = RESULT_FIELDS
    if all_probabilities:
        result_fields += tuple((label, f"p_{label.split(',')[-1].lower()}", pa.float32())
                               for label in LABELS)

    output.parent.mkdir(parents=True, exist_ok=True)
    check_disk_space(output.parent)
    scanned = eligible_rows = labeled = 0
    cache_hits = model_inputs = 0
    cache = OrderedDict()
    model_metadata = None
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
            [INPUT_SCHEMA.field("doi"), INPUT_SCHEMA.field("author_position"),
             *(pa.field(name, data_type) for _, name, data_type in result_fields)],
            metadata={
                "authors_input": str(authors),
                "authors_rows": str(source.metadata.num_rows),
                "eligibility": f"name_complete = true AND {conflict_column} = false",
                "model": "ethnicolr.estimate_wikipedia_full_name",
                "ethnicolr_version": version("ethnicolr"),
                "model_input": "given and family as stored in authors.parquet",
                "name_cache_size": str(cache_size),
                "category_labels": json.dumps(LABELS),
                "probability_columns": json.dumps(
                    {name: label for label, name, _ in result_fields[len(RESULT_FIELDS):]}
                ),
            },
        )
        partial = Path(directory) / output.name
        with pq.ParquetWriter(partial, schema, compression="zstd") as writer:
            for number, batch in enumerate(
                source.iter_batches(batch_size=batch_rows, columns=input_schema.names), start=1
            ):
                scanned += batch.num_rows
                eligible = batch.filter(pc.and_(
                    batch.column("name_complete"), pc.invert(batch.column(conflict_column))
                ), null_selection_behavior="drop")
                eligible_rows += eligible.num_rows
                if eligible.num_rows:
                    check_disk_space(output.parent)
                    for field in ("doi", "author_position", "given", "family"):
                        if eligible.column(field).null_count:
                            raise ValueError(f"Missing {field} in eligible author rows")
                    result, metadata, hits, inputs = classify_batch(
                        eligible, estimate_wikipedia_full_name, result_fields, schema, cache, cache_size
                    )
                    cache_hits += hits
                    model_inputs += inputs
                    if metadata is not None:
                        if model_metadata is None:
                            model_metadata = metadata
                            writer.add_key_value_metadata(model_metadata)
                        elif metadata != model_metadata:
                            raise ValueError("Ethnicolr model metadata changed between batches")
                    writer.write_batch(result)
                    labeled += result.num_rows - result.column("ethnicity_estimate").null_count
                if number == 1 or number % 20 == 0:
                    print(f"Scanned {scanned:,} of {source.metadata.num_rows:,} rows. "
                          f"Processed {eligible_rows:,} eligible positions. "
                          f"Name pairs reused from earlier batches: {cache_hits:,}. "
                          f"Sent to Ethnicolr: {model_inputs:,}.", flush=True)

        with pq.ParquetFile(partial) as result:
            if (
                scanned != source.metadata.num_rows
                or result.metadata.num_rows != eligible_rows
                or not result.schema_arrow.equals(schema)
            ):
                raise ValueError("Ethnicity output schema or row counts do not reconcile")
        output.hardlink_to(partial)
    print(f"Wrote {eligible_rows:,} positions to {output}. "
          f"{labeled:,} received estimates, {eligible_rows - labeled:,} have no label, "
          f"and {scanned - eligible_rows:,} input positions were ineligible.", flush=True)
    print(f"Name pairs reused from earlier batches: {cache_hits:,}. "
          f"Sent to Ethnicolr: {model_inputs:,}.", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--authors", type=Path, default=Path("outputs/authors.parquet"))
    parser.add_argument("--output", type=Path, default=Path("outputs/author_ethnicity.parquet"))
    parser.add_argument("--batch-rows", type=int, default=16_384,
                        help="Maximum number of input author positions per batch")
    parser.add_argument("--cache-size", type=int, default=DEFAULT_CACHE_SIZE,
                        help="Maximum name pairs to retain across batches (default 500,000, or 0 to disable)")
    parser.add_argument("--all-probabilities", action="store_true",
                        help="Save all 13 category probabilities. This increases the output size.")
    args = parser.parse_args()
    classify_authors(**vars(args))


if __name__ == "__main__":
    main()
