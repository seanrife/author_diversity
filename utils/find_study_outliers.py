"""Flag unusual values and data inconsistencies in study_data.parquet.

Run from the repository root with poetry run python -m utils.find_study_outliers.
This is a review screen. It leaves the study dataset intact. Count thresholds
are pooled across fields and publication years.
"""

import argparse
from datetime import date
import json
from math import isfinite
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import pyarrow.parquet as pq

from src.lib.duckdb_batches import check_disk_space, configure_connection


CITATION_COUNTS = ("supporting", "contradicting", "mentioning", "total")
COUNT_COLUMNS = (*CITATION_COUNTS, "author_count")


def upper_fence(frequencies, iqr_multiplier):
    """Calculate an exact upper fence from integer counts and their frequencies.

    Use nearest-rank quartiles on positive values. A zero interquartile
    range is common for sparse counts, so use the 99th percentile in that case.
    """
    positive_rows = sum((frequencies or {}).values())
    if not positive_rows:
        return {"positive_rows": 0, "upper_limit": None}

    # The rank is ceil(positive_rows * percentile / 100), starting at one.
    ranks = [(positive_rows * percentile + 99) // 100 for percentile in (25, 75, 99)]
    quantiles = []
    cumulative = 0
    for value, count in sorted(frequencies.items()):
        cumulative += count
        while len(quantiles) < len(ranks) and cumulative >= ranks[len(quantiles)]:
            quantiles.append(value)
        if len(quantiles) == len(ranks):
            break

    q1, q3, p99 = quantiles
    iqr = q3 - q1
    return {
        "positive_rows": positive_rows,
        "q1": q1,
        "q3": q3,
        "upper_limit": q3 + iqr_multiplier * iqr if iqr else p99,
        "rule": "upper IQR fence" if iqr else "99th percentile",
    }


def find_outliers(source, output, *, min_year, max_year, iqr_multiplier):
    """Write each flagged source row once, with all applicable review flags."""
    if not 1 <= min_year <= max_year:
        raise ValueError("Years must be positive and the minimum cannot exceed the maximum")
    if not isfinite(iqr_multiplier) or iqr_multiplier <= 0:
        raise ValueError("The IQR multiplier must be finite and positive")
    if output.exists():
        raise FileExistsError(f"Output already exists at {output}")

    output.parent.mkdir(parents=True, exist_ok=True)
    check_disk_space(output.parent)
    with TemporaryDirectory(dir=output.parent) as directory, duckdb.connect() as db:
        scratch = Path(directory)
        configure_connection(db, scratch, memory_limit="4GB", threads=4)

        # Histograms retain one counter per distinct positive value. This
        # avoids sorting hundreds of millions of rows to get exact quantiles.
        histograms = ", ".join(
            f"histogram({column}) FILTER (WHERE {column} > 0)" for column in COUNT_COLUMNS
        )
        print(f"Calculating outlier thresholds from {source}.", flush=True)
        [(source_rows, *frequencies)] = db.execute(
            f"SELECT count(*), {histograms} FROM read_parquet(?, hive_partitioning = false)",
            [str(source)],
        ).fetchall()
        fences = {
            column: upper_fence(histogram, iqr_multiplier)
            for column, histogram in zip(COUNT_COLUMNS, frequencies, strict=True)
        }
        metadata = {
            "study_data_input": str(source),
            "study_data_rows": str(source_rows),
            "publication_year_range": json.dumps([min_year, max_year]),
            "iqr_multiplier": str(iqr_multiplier),
            "count_outlier_thresholds": json.dumps(fences),
            "source_row_number": "One-based row number in the input Parquet file",
        }

        # Bounds are inclusive. A zero count or an unavailable value does
        # not itself flag a row. Nonfinite Blau values violate the index range.
        # Compare each citation class with total because the classes need
        # not account for every citation in the source.
        count_flags = ",\n".join(
            f"CASE WHEN {column} < 0 THEN 'negative_{column}' END, "
            f"CASE WHEN {column} > $high_{column} THEN 'high_{column}' END"
            for column in COUNT_COLUMNS
        )
        partial = scratch / output.name
        print("Scanning study rows for outliers.", flush=True)
        [(written,)] = db.execute(f"""
            COPY (
                WITH flagged AS (
                    SELECT file_row_number + 1 AS source_row_number,
                           doi, year, field_name, author_count, author_count_source,
                           supporting, contradicting, mentioning, total, gender_blau, ethnicity_blau,
                           list_filter([
                               CASE WHEN year < $min_year THEN 'early_publication_year' END,
                               CASE WHEN year > $max_year THEN 'future_publication_year' END,
                               {count_flags},
                               CASE WHEN total < greatest(supporting, contradicting, mentioning)
                                    THEN 'citation_class_exceeds_total' END,
                               CASE WHEN NOT isfinite(gender_blau) OR gender_blau NOT BETWEEN 0 AND 1
                                    THEN 'invalid_gender_blau' END,
                               CASE WHEN NOT isfinite(ethnicity_blau) OR ethnicity_blau NOT BETWEEN 0 AND 1
                                    THEN 'invalid_ethnicity_blau' END,
                               CASE WHEN author_count BETWEEN 0 AND 1
                                         AND (gender_blau IS NOT NULL OR ethnicity_blau IS NOT NULL)
                                    THEN 'blau_with_fewer_than_two_authors' END
                           ], lambda flag: flag IS NOT NULL) AS outlier_flags
                    FROM read_parquet($source, hive_partitioning = false, file_row_number = true)
                )
                SELECT * FROM flagged WHERE len(outlier_flags) > 0
            ) TO $destination (FORMAT PARQUET, COMPRESSION ZSTD, KV_METADATA $metadata)
        """, {
            "source": str(source), "destination": str(partial), "metadata": metadata,
            "min_year": min_year, "max_year": max_year,
            **{f"high_{column}": fence["upper_limit"] for column, fence in fences.items()},
        }).fetchall()
        if pq.read_metadata(partial).num_rows != written or written > source_rows:
            raise ValueError("Outlier row count does not reconcile with input and output")

        summary = db.execute("""
            SELECT flag, count(*) AS rows
            FROM (SELECT unnest(outlier_flags) AS flag FROM read_parquet(?))
            GROUP BY flag ORDER BY rows DESC, flag
        """, [str(partial)]).fetchall()
        output.hardlink_to(partial)

    for column, fence in fences.items():
        if fence["upper_limit"] is None:
            print(f"{column}: no positive values")
        else:
            print(f"{column}: flag values above {fence['upper_limit']:g} ({fence['rule']})")
    for flag, count in summary:
        print(f"{flag}: {count:,}")
    print(f"Flagged {written:,} of {source_rows:,} rows. Wrote {output}.")


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--input", dest="source", type=Path, default=Path("outputs/study_data.parquet"))
    parser.add_argument("--output", type=Path, default=Path("outputs/study_data_outliers.parquet"))
    parser.add_argument("--min-year", type=int, default=1800,
                        help="Flag publication years below this value (default 1800)")
    parser.add_argument("--max-year", type=int, default=date.today().year,
                        help="Flag publication years above this value (default current year)")
    parser.add_argument("--iqr-multiplier", type=float, default=3.0,
                        help="Flag positive counts above Q3 plus this multiple of IQR (default 3)")
    find_outliers(**vars(parser.parse_args()))


if __name__ == "__main__":
    main()
