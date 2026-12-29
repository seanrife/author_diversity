"""Write name-based ethnicity estimates for complete, conflict-free author rows.

Use Ethnicolr 2.1.1's Wikipedia/Wikidata full-name estimator. Pass the
given and family fields as stored, including middle names in given.
Ethnicolr performs its own name normalization and may abstain, for example
when it encounters an unsupported script. The estimates describe name
patterns in the reference population. They do not establish an author's
ethnicity, ancestry, or identity.

The first inference may download the package-pinned model weights.
ETHNICOLR_MODEL_DIR can point to an existing local mirror of the weights.
"""

import argparse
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
    ("conflict", pa.bool_()),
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


def classify_batch(batch, predict, result_fields, schema):
    """Score distinct full names within a batch and restore the original row order."""
    names = batch.select(["given", "family"]).to_pandas()
    unique = names.drop_duplicates(ignore_index=True)
    estimates = predict(unique, "family", "given")
    if not estimates.index.equals(unique.index):
        raise ValueError("Ethnicolr did not preserve the input name index")
    unexpected = set(estimates["predicted_label"].dropna().unique()) - set(LABELS)
    if unexpected or not set(LABELS).issubset(estimates.columns):
        raise ValueError("Unexpected categories from the Ethnicolr full-name model")

    # Translate each original name pair to its row in the deduplicated table.
    # Name pairs are only used for prediction. The author keys are unchanged.
    name_rows = {pair: i for i, pair in enumerate(unique.itertuples(index=False, name=None))}
    indices = pa.array(
        [name_rows[pair] for pair in names.itertuples(index=False, name=None)],
        type=pa.int32(),
    )
    columns = [batch.column("doi"), batch.column("author_position")]
    for source, _, data_type in result_fields:
        values = pa.Array.from_pandas(estimates[source], type=data_type)
        columns.append(pc.take(values, indices))
    metadata = {}
    for key in MODEL_METADATA:
        values = estimates[key].dropna().unique()
        if len(values) > 1:
            raise ValueError(f"Multiple values for model metadata field {key}")
        if len(values):
            metadata[key] = str(values[0])
    return pa.RecordBatch.from_arrays(columns, schema=schema), metadata


def classify_authors(authors, output, *, batch_rows=16_384, all_probabilities=False):
    """Stream one row per eligible position to a validated Parquet export."""
    from ethnicolr import estimate_wikipedia_full_name

    if batch_rows < 1:
        raise ValueError("Batch size must be positive")
    if output.exists():
        raise FileExistsError(f"Output already exists at {output}")
    result_fields = RESULT_FIELDS
    if all_probabilities:
        result_fields += tuple((label, f"p_{label.split(',')[-1].lower()}", pa.float32())
                               for label in LABELS)

    output.parent.mkdir(parents=True, exist_ok=True)
    check_disk_space(output.parent)
    scanned = eligible_rows = labeled = 0
    model_metadata = None
    with (
        pq.ParquetFile(authors) as source,
        TemporaryDirectory(dir=output.parent) as directory,
    ):
        for field in INPUT_SCHEMA:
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
                "eligibility": "name_complete = true AND conflict = false",
                "model": "ethnicolr.estimate_wikipedia_full_name",
                "ethnicolr_version": version("ethnicolr"),
                "model_input": "given and family as stored in authors.parquet",
                "category_labels": json.dumps(LABELS),
                "probability_columns": json.dumps(
                    {name: label for label, name, _ in result_fields[len(RESULT_FIELDS):]}
                ),
            },
        )
        partial = Path(directory) / output.name
        with pq.ParquetWriter(partial, schema, compression="zstd") as writer:
            for number, batch in enumerate(
                source.iter_batches(batch_size=batch_rows, columns=INPUT_SCHEMA.names), start=1
            ):
                scanned += batch.num_rows
                eligible = batch.filter(pc.and_(
                    batch.column("name_complete"), pc.invert(batch.column("conflict"))
                ), null_selection_behavior="drop")
                eligible_rows += eligible.num_rows
                if eligible.num_rows:
                    check_disk_space(output.parent)
                    for field in ("doi", "author_position", "given", "family"):
                        if eligible.column(field).null_count:
                            raise ValueError(f"Missing {field} in eligible author rows")
                    result, metadata = classify_batch(
                        eligible, estimate_wikipedia_full_name, result_fields, schema
                    )
                    if model_metadata is None:
                        model_metadata = metadata
                        writer.add_key_value_metadata(model_metadata)
                    elif metadata != model_metadata:
                        raise ValueError("Ethnicolr model metadata changed between batches")
                    writer.write_batch(result)
                    labeled += result.num_rows - result.column("ethnicity_estimate").null_count
                if number == 1 or number % 20 == 0:
                    print(f"Scanned {scanned:,} of {source.metadata.num_rows:,} rows. "
                          f"Processed {eligible_rows:,} eligible positions.", flush=True)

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


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--authors", type=Path, default=Path("outputs/authors.parquet"))
    parser.add_argument("--output", type=Path, default=Path("outputs/author_ethnicity.parquet"))
    parser.add_argument("--batch-rows", type=int, default=16_384,
                        help="Maximum number of input author positions per batch")
    parser.add_argument("--all-probabilities", action="store_true",
                        help="Save all 13 category probabilities. This increases the output size.")
    args = parser.parse_args()
    classify_authors(**vars(args))


if __name__ == "__main__":
    main()
