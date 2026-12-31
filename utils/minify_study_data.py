"""Export the study rows with complete citation classifications, year and Blau indices.

Run from the repository root with poetry run python utils/minify_study_data.py.
Treat nulls and floating-point NaNs as missing. Keep zeros, including citation
counts set to zero by the study merge. Other retained columns may contain nulls.
"""

import argparse
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq


DROP_COLUMNS = ("doi", "authors", "author_count_source")
REQUIRED_VALUES = (
    "supporting", "contradicting", "mentioning", "year", "gender_blau", "ethnicity_blau",
)


def minify_study_data(source, output, *, batch_rows=250_000):
    """Stream selected rows into a new Parquet file, preserving column types and order."""
    if batch_rows < 1:
        raise ValueError("Batch size must be positive")
    if output.exists():
        raise FileExistsError(f"Output already exists at {output}")

    with pq.ParquetFile(source) as reader:
        schema = reader.schema_arrow
        missing = [name for name in REQUIRED_VALUES if name not in schema.names]
        if missing:
            raise ValueError(f"Missing required columns in {source}: {', '.join(missing)}")

        # Keep the upstream measurement rules, but discard descriptions of
        # the original DOI and any pandas layout that refers to removed columns.
        metadata = dict(schema.metadata or {})
        metadata.pop(b"doi_match", None)
        metadata.pop(b"pandas", None)
        metadata.update({
            "study_data_input": str(source),
            "study_data_rows": str(reader.metadata.num_rows),
            "removed_columns": ", ".join(DROP_COLUMNS),
            "row_filter": "Exclude nulls and NaNs in " + ", ".join(REQUIRED_VALUES),
        })
        retained = [field for field in schema if field.name not in DROP_COLUMNS]
        output_schema = pa.schema(retained, metadata=metadata)

        output.parent.mkdir(parents=True, exist_ok=True)
        scanned = written = 0
        with TemporaryDirectory(dir=output.parent) as directory:
            partial = Path(directory) / output.name
            with pq.ParquetWriter(partial, output_schema, compression="zstd") as writer:
                # Project before reading so the large JSON bylines stay on disk.
                for batch in reader.iter_batches(columns=output_schema.names, batch_size=batch_rows):
                    scanned += batch.num_rows
                    missing_value = pa.scalar(False)
                    for name in REQUIRED_VALUES:
                        missing_value = pc.or_(missing_value, pc.is_null(batch.column(name), nan_is_null=True))
                    selected = batch.filter(pc.invert(missing_value))
                    if selected.num_rows:
                        writer.write_batch(selected)
                        written += selected.num_rows

            if scanned != reader.metadata.num_rows:
                raise ValueError("Scanned row count differs from the study input")
            with pq.ParquetFile(partial) as result:
                if (result.metadata.num_rows != written
                        or not result.schema_arrow.equals(output_schema, check_metadata=True)):
                    raise ValueError("Minified Parquet row count or schema differs from the selected data")
            # Publish only the validated file. A concurrent export cannot be overwritten.
            output.hardlink_to(partial)

    print(f"Wrote {written:,} of {scanned:,} rows to {output}. Dropped {scanned - written:,} rows.")


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--input", type=Path, default=Path("outputs/study_data.parquet"))
    parser.add_argument("--output", type=Path, default=Path("outputs/study_data_minified.parquet"))
    parser.add_argument("--batch-rows", type=int, default=250_000)
    args = parser.parse_args()
    minify_study_data(args.input, args.output, batch_rows=args.batch_rows)


if __name__ == "__main__":
    main()
