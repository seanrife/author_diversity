"""Export one top-level column from a Parquet file."""
import argparse
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq


def export_column(source, column, destination, *, batch_rows=100_000):
    """Copy one column, limiting each input batch to batch_rows rows."""
    if batch_rows < 1:
        raise ValueError("Batch size must be positive")
    with pq.ParquetFile(source) as reader:
        schema = reader.schema_arrow
        if column not in schema.names:
            raise ValueError(f"Column {column!r} not found. Available: {schema.names}")
        output_schema = pa.schema([schema.field(column)])

        # Exclusive creation protects the input and any existing output.
        with destination.open("xb") as output:
            try:
                with pq.ParquetWriter(output, output_schema) as writer:
                    for batch in reader.iter_batches(columns=[column], batch_size=batch_rows):
                        writer.write_batch(batch)
            except BaseException:
                output.close()
                destination.unlink()
                raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("column")
    parser.add_argument("destination", type=Path)
    parser.add_argument("--batch-rows", type=int, default=100_000,
                        help="Maximum rows per input batch (default 100,000)")
    args = parser.parse_args()
    try:
        export_column(args.source, args.column, args.destination, batch_rows=args.batch_rows)
    except (OSError, ValueError, KeyError) as error:
        parser.error(str(error))
