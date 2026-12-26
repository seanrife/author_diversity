"""Verify that DOI matches combine correctly across snapshot batches."""

from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from src.map_openalex_dois import OUTPUT_SCHEMA, SNAPSHOT_DATE, map_dois


class MapOpenAlexDoisTest(unittest.TestCase):
    def test_failed_works_read_cleans_up_scratch_and_partial_output(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            study = root / "doi_list.parquet"
            pq.write_table(pa.table({"doi": ["10.1234/example"]}), study)
            with self.assertRaisesRegex(duckdb.IOException, "No files found"):
                map_dois(study, root / "mapping.parquet", [str(root / "missing.parquet")],
                         partitions=1, partitions_per_pass=1, threads=1)
            self.assertEqual(set(root.iterdir()), {study})

    def test_matches_across_batches(self):
        ambiguous = "10.1234/ambiguous"
        unique = "10.1234/unique"
        unmatched = "10.1234/unmatched"
        variant = " HTTPS://DOI.ORG/10.1234/AMBIGUOUS "
        with TemporaryDirectory() as directory:
            root = Path(directory)
            study = root / "doi_list.parquet"
            output = root / "mapping.parquet"
            pq.write_table(pa.table({"doi": [
                ambiguous, variant, ambiguous, unique, unmatched, None,
            ]}), study)

            # Ambiguity is visible only after combining the two file batches.
            # The repeated W3 is still a single unique candidate.
            first = root / "works_1.parquet"
            second = root / "works_2.parquet"
            pq.write_table(pa.table({
                "doi": [ambiguous, unique, "10.1234/outside-study"],
                "id": ["W2", "W3", "W4"],
            }), first)
            pq.write_table(pa.table({
                "doi": [ambiguous, unique, None],
                "id": ["W1", "W3", "W5"],
            }), second)

            map_dois(study, output, [str(first), str(second)], file_batch_size=1, study_batch_rows=2,
                     partitions=8, partitions_per_pass=2, memory_limit="256MB", threads=1)
            result = pq.read_table(output)
            self.assertEqual(result.schema.metadata[b"openalex_snapshot_date"],
                             SNAPSHOT_DATE.encode())
            self.assertTrue(result.schema.equals(OUTPUT_SCHEMA))
            self.assertEqual(set(root.iterdir()), {study, output, first, second})

        rows = Counter(
            (row["doi"], row["openalex_id"], tuple(row["candidate_openalex_ids"] or ()))
            for row in result.to_pylist()
        )
        self.assertEqual(rows, {
            (ambiguous, None, ("W1", "W2")): 2,
            (variant, None, ("W1", "W2")): 1,
            (unique, "W3", ()): 1,
            (unmatched, None, ()): 1,
            (None, None, ()): 1,
        })
