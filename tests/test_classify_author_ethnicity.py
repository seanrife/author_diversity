"""Check the ethnicity export against hand-picked predictions on fake names."""

from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import ModuleType
import unittest
from unittest.mock import Mock, patch

import pyarrow as pa
import pyarrow.parquet as pq

from src.classify_author_ethnicity import LABELS, classify_authors


BRITISH = "GreaterEuropean,British"
JAPANESE = "Asian,GreaterEastAsian,Japanese"


def predict_names(names, surname_column, first_name_column):
    """Stand in for Ethnicolr with two known distributions and one abstention."""
    distributions = {
        ("Julia M.", "Bennett"): {BRITISH: 0.75, JAPANESE: 0.25},
        ("Aki", "Sato"): {BRITISH: 0.125, JAPANESE: 0.875},
        ("小春", "佐藤"): None,
    }
    pairs = names[[first_name_column, surname_column]].itertuples(index=False, name=None)
    rows = [distributions[pair] for pair in pairs]
    result = names.copy()
    for label in LABELS:
        result[label] = [row.get(label, 0.0) if row else None for row in rows]
    result["predicted_label"] = [max(row, key=row.get) if row else None for row in rows]
    result["predicted_probability"] = [max(row.values()) if row else None for row in rows]
    result["scored"] = [row is not None for row in rows]
    result["script_supported"] = result["scored"]
    result["abstained"] = ~result["scored"]
    result["abstention_reason"] = [None if row else "unsupported-script" for row in rows]
    result["model_id"] = "wikipedia-full-name"
    result["model_revision"] = "test-revision"
    result["reference_population"] = "test reference data"
    result["calibration_status"] = "test calibration status"
    return result


class ClassifyAuthorEthnicityTest(unittest.TestCase):
    def test_export_preserves_eligible_positions_and_abstentions(self):
        first_doi = "10.1234/first"
        second_doi = "10.1234/second"
        authors = pa.table({
            "doi": [first_doi, second_doi, first_doi, first_doi,
                    second_doi, second_doi, second_doi, second_doi],
            "author_position": [1, 1, 2, 3, 2, 3, 4, 5],
            "given": ["Julia M.", "Julia M.", "小春", "Excluded",
                      "J.", "Excluded", "Aki", "Excluded"],
            "family": ["Bennett", "Bennett", "佐藤", "Conflict",
                       "Incomplete", "Unknown", "Sato", "Unknown"],
            "name_complete": [True, True, True, True, False, True, True, None],
            "conflict": [False, False, False, True, False, None, False, False],
        })

        for all_probabilities in (False, True):
            with self.subTest(all_probabilities=all_probabilities), TemporaryDirectory() as directory:
                input_path = Path(directory) / "authors.parquet"
                output_path = Path(directory) / "author_ethnicity.parquet"
                pq.write_table(authors, input_path)
                mock_ethnicolr = ModuleType("ethnicolr")
                predict = Mock(side_effect=predict_names)
                mock_ethnicolr.estimate_wikipedia_full_name = predict
                with (
                    patch.dict(sys.modules, {"ethnicolr": mock_ethnicolr}),
                    patch("src.classify_author_ethnicity.version", return_value="2.1.1"),
                ):
                    classify_authors(input_path, output_path, batch_rows=4,
                                     all_probabilities=all_probabilities)
                result = pq.read_table(output_path)
                metadata = pq.read_metadata(output_path).metadata
                self.assertEqual(set(Path(directory).iterdir()), {input_path, output_path})

                # The repeated name is scored once, then filled back into
                # both positions, even though they are from different papers.
                self.assertEqual(predict.call_count, 2)
                for call, expected in zip(predict.call_args_list, [
                    [("Julia M.", "Bennett"), ("小春", "佐藤")], [("Aki", "Sato")],
                ]):
                    names, surname_column, first_name_column = call.args
                    self.assertEqual((surname_column, first_name_column), ("family", "given"))
                    self.assertEqual(list(names.itertuples(index=False, name=None)), expected)

                self.assertEqual(result.column("doi").to_pylist(),
                                 [first_doi, second_doi, first_doi, second_doi])
                self.assertEqual(result.column("author_position").to_pylist(), [1, 1, 2, 4])
                self.assertEqual(result.column("ethnicity_estimate").to_pylist(),
                                 [BRITISH, BRITISH, None, JAPANESE])
                self.assertEqual(result.column("predicted_probability").to_pylist(),
                                 [0.75, 0.75, None, 0.875])
                self.assertEqual(result.column("scored").to_pylist(), [True, True, False, True])
                self.assertEqual(result.column("script_supported").to_pylist(), [True, True, False, True])
                self.assertEqual(result.column("abstained").to_pylist(), [False, False, True, False])
                self.assertEqual(result.column("abstention_reason").to_pylist(),
                                 [None, None, "unsupported-script", None])
                self.assertEqual(result.schema.field("author_position").type, pa.int64())
                self.assertEqual(result.schema.field("predicted_probability").type, pa.float32())
                self.assertEqual(metadata[b"model_revision"], b"test-revision")
                if all_probabilities:
                    self.assertEqual(result.num_columns, 21)
                    self.assertEqual(result.column("p_british").to_pylist(), [0.75, 0.75, None, 0.125])
                    self.assertEqual(result.column("p_japanese").to_pylist(), [0.25, 0.25, None, 0.875])
                else:
                    self.assertEqual(result.num_columns, 8)
