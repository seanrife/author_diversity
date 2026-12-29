"""Check the gender export with hand-picked reference scores and author rows."""

from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import nomquamgender as nqg
import pyarrow as pa
import pyarrow.parquet as pq

from src.classify_author_gender import classify_authors


class ClassifyAuthorGenderTest(unittest.TestCase):
    def test_eligible_positions_keep_scores_and_abstentions(self):
        # Use the real library lookup with a tiny reference table so we know
        # the exact result for each name, including the classification cutoffs.
        model = nqg.NBGC(reference={
            "julia": [3, 120, 0.9],
            "morgan": [2, 55, 0.5],
            "robin": [1, 0, 0.1],
        })
        doi = "10.1234/fixture"
        authors = pa.table({
            "doi": [doi] * 8,
            "author_position": list(range(1, 9)),
            "given": ["Julia M.", "Morgan", "Unknownname", "Robin",
                      "Julia M.", "J.", "Julia", "Julia"],
            "name_complete": [True, True, True, True, True, False, True, True],
            "conflict": [False, False, False, False, False, False, True, None],
        })

        with TemporaryDirectory() as directory:
            input_path = Path(directory) / "authors.parquet"
            output_path = Path(directory) / "author_gender.parquet"
            pq.write_table(authors, input_path)
            with patch("src.classify_author_gender.nqg.NBGC", return_value=model):
                classify_authors(input_path, output_path, batch_rows=2)
            result = pq.read_table(output_path)
            self.assertEqual(set(Path(directory).iterdir()), {input_path, output_path})

        self.assertEqual(result.column("doi").to_pylist(), [doi] * 5)
        self.assertEqual(result.column("author_position").to_pylist(), [1, 2, 3, 4, 5])
        self.assertEqual(result.column("gender_estimate").to_pylist(),
                         ["gf", None, None, "gm", "gf"])
        self.assertEqual(result.column("p_gendered_female").to_pylist(),
                         [0.9, 0.5, None, 0.1, 0.9])
        self.assertEqual(result.column("name_used").to_pylist(),
                         ["julia", "morgan", None, "robin", "julia"])
        self.assertEqual(result.column("reference_sources").to_pylist(), [3, 2, 0, 1, 3])
        self.assertEqual(result.column("reference_count").to_pylist(), [120, 55, 0, 0, 120])
        self.assertEqual(result.schema.field("p_gendered_female").type, pa.float64())
        self.assertEqual(result.schema.metadata[b"max_uncertainty"], b"0.1")

    def test_classification_blocked_takes_precedence_over_audit_conflict(self):
        model = nqg.NBGC(reference={"julia": [3, 120, 0.9]})
        authors = pa.table({
            "doi": ["10.1234/fixture"] * 4,
            "author_position": [1, 2, 3, 4],
            "given": ["Julia", "Julia", "J.", "Julia"],
            "name_complete": [True, True, False, True],
            "conflict": [True, True, False, False],
            "classification_blocked": [False, True, False, None],
        })
        with TemporaryDirectory() as directory:
            input_path = Path(directory) / "authors.parquet"
            output_path = Path(directory) / "author_gender.parquet"
            pq.write_table(authors, input_path)
            with patch("src.classify_author_gender.nqg.NBGC", return_value=model):
                classify_authors(input_path, output_path, batch_rows=2)
            result = pq.read_table(output_path)

        self.assertEqual(result.column("author_position").to_pylist(), [1])
        self.assertEqual(result.column("gender_estimate").to_pylist(), ["gf"])
        self.assertEqual(result.schema.metadata[b"eligibility"],
                         b"name_complete = true AND classification_blocked = false")
