"""Check adjusted Blau indices with hand-counted pairs on small teams."""

from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import pyarrow as pa
import pyarrow.parquet as pq

from src.compute_diversity import compute_diversity


class ComputeDiversityTest(unittest.TestCase):
    def test_each_dimension_uses_its_own_classified_authors(self):
        mixed = "10.1234/mixed"
        partial = "10.1234/partial"
        one = "10.1234/one"
        missing = "10.1234/missing"
        british = "GreaterEuropean,British"
        japanese = "Asian,GreaterEastAsian,Japanese"

        gender = pa.table({
            "doi": [mixed, mixed, mixed, mixed, partial, one, missing],
            "author_position": [1, 2, 3, 5, 1, 1, 1],
            "gender_estimate": ["gf", "gf", "gm", None, "gm", None, None],
        })
        ethnicity = pa.table({
            "doi": [mixed, mixed, mixed, partial, partial, one, missing],
            "author_position": [2, 4, 5, 1, 2, 1, 1],
            "ethnicity_estimate": [british, japanese, None, british, british, japanese, None],
            "scored": [True, True, False, True, True, True, False],
            "abstained": [False, False, True, False, False, False, True],
        })
        with TemporaryDirectory() as directory:
            root = Path(directory)
            gender_path = root / "gender.parquet"
            ethnicity_path = root / "ethnicity.parquet"
            output = root / "diversity.parquet"
            pq.write_table(gender, gender_path)
            pq.write_table(ethnicity, ethnicity_path)
            compute_diversity(gender_path, ethnicity_path, output, partitions=3,
                              partitions_per_pass=1, threads=1)
            result = pq.read_table(output)
            self.assertEqual(set(root.iterdir()), {gender_path, ethnicity_path, output})

        expected = {
            # Two of three distinct gender pairs differ. The two authors
            # classified for ethnicity differ, including one without gender.
            mixed: (2 / 3, 1.0),
            # One gender label yields null. Both ethnicity labels agree.
            partial: (None, 0.0),
            # One valid label retains the DOI even when both indices are null.
            one: (None, None),
        }
        self.assertEqual(result.column_names, ["doi", "gender_blau", "ethnicity_blau"])
        self.assertEqual(result.num_rows, len(expected))
        self.assertEqual({
            row["doi"]: (row["gender_blau"], row["ethnicity_blau"])
            for row in result.to_pylist()
        }, expected)
        self.assertEqual(result.schema.field("gender_blau").type, pa.float64())
        self.assertEqual(result.schema.field("ethnicity_blau").type, pa.float64())
