"""Check adjusted Blau indices with hand-counted pairs on small teams."""

from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from src.compute_diversity import compute_diversity
from src.merge_study_data import merge_study_data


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

    def test_paper_merge_preserves_citation_rows_and_counts_original_bylines(self):
        matched = "10.1234/matched"
        variant = "https://doi.org/10.1234/MATCHED"
        citations = pa.table({
            "doi": [matched, variant, "10.1234/unmatched", None, "10.1234/no-array"],
            "authors": ['[{"given":"Ada"},{}]', "[]", "[{", None, '{"given":"Ada"}'],
            "year": [2021, 2022, 2023, 2024, 2025],
            "supporting": [None, 0, 1, 2, 3],
        })
        diversity = pa.table({
            "doi": [matched],
            "gender_blau": [1.0],
            "ethnicity_blau": pa.array([None], type=pa.float64()),
        })
        fields = pa.table({
            "doi": [matched, variant, "10.1234/unmatched"],
            "field_id": pa.array([32, 32, None], type=pa.int32()),
        })
        with TemporaryDirectory() as directory:
            root = Path(directory)
            citation_path = root / "citations.parquet"
            diversity_path = root / "diversity.parquet"
            fields_path = root / "fields.parquet"
            dictionary_path = root / "openalex_fields.csv"
            output = root / "study_data.parquet"
            pq.write_table(citations, citation_path)
            pq.write_table(diversity, diversity_path)
            pq.write_table(fields, fields_path)
            dictionary_path.write_text(
                "field_id,field_name,domain_name\n32,Psychology,Social Sciences\n",
                encoding="utf-8",
            )
            merge_study_data(citation_path, diversity_path, fields_path, dictionary_path, output,
                             partitions=3, partitions_per_pass=1, threads=1)
            result = pq.read_table(output).sort_by("year")
            self.assertEqual(set(root.iterdir()), {
                citation_path, diversity_path, fields_path, dictionary_path, output,
            })

        self.assertEqual(result.select(citations.column_names).to_pylist(), citations.to_pylist())
        self.assertEqual(result.column_names, citations.column_names + [
            "gender_blau", "ethnicity_blau", "field_name", "domain_name", "author_count",
        ])
        self.assertEqual(result.column("gender_blau").to_pylist(), [1.0, 1.0, None, None, None])
        self.assertEqual(result.column("ethnicity_blau").to_pylist(), [None] * 5)
        self.assertEqual(result.column("field_name").to_pylist(), ["Psychology"] * 2 + [None] * 3)
        self.assertEqual(result.column("domain_name").to_pylist(), ["Social Sciences"] * 2 + [None] * 3)
        self.assertEqual(result.column("author_count").to_pylist(), [2, 0, None, None, None])
        self.assertEqual(result.schema.field("author_count").type, pa.int64())

    def test_paper_merge_rejects_duplicate_normalized_diversity_dois(self):
        """A paper must have a single diversity row after DOI normalization."""
        doi = "10.1234/paper"
        citations = pa.table({"doi": [doi], "authors": ["[]"]})
        diversity = pa.table({
            "doi": [doi, "https://doi.org/10.1234/PAPER"],
            "gender_blau": [0.0, 1.0],
            "ethnicity_blau": [1.0, 0.0],
        })
        fields = pa.table({
            "doi": [doi],
            "field_id": pa.array([32], type=pa.int32()),
        })
        with TemporaryDirectory() as directory:
            root = Path(directory)
            citation_path = root / "citations.parquet"
            diversity_path = root / "diversity.parquet"
            fields_path = root / "fields.parquet"
            dictionary_path = root / "openalex_fields.csv"
            output = root / "study_data.parquet"
            pq.write_table(citations, citation_path)
            pq.write_table(diversity, diversity_path)
            pq.write_table(fields, fields_path)
            dictionary_path.write_text(
                "field_id,field_name,domain_name\n32,Psychology,Social Sciences\n",
                encoding="utf-8",
            )

            with self.assertRaisesRegex(duckdb.InvalidInputException, "Duplicate DOI in diversity input"):
                merge_study_data(citation_path, diversity_path, fields_path, dictionary_path, output,
                                 partitions=3, partitions_per_pass=1, threads=1)

            self.assertEqual(set(root.iterdir()), {
                citation_path, diversity_path, fields_path, dictionary_path,
            })
