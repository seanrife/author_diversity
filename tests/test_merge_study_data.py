"""Check paper-level joins and author counts with small Parquet fixtures."""

from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from src.merge_study_data import merge_study_data


class MergeStudyDataTest(unittest.TestCase):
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
