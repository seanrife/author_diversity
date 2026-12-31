"""Check paper-level joins, author counts and sample selection with small Parquet fixtures."""

from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from src.lib.doi import author_exclusion_path
from src.merge_study_data import merge_study_data
from utils import find_study_outliers
from utils.minify_study_data import minify_study_data


class MinifyStudyDataTest(unittest.TestCase):
    def test_only_the_six_required_values_determine_which_rows_survive(self):
        # The first row has zeros and missing optional values. Each middle
        # row is missing one required value. The final row is complete.
        study = pa.table({
            "doi": ["10.1/example"] * 9,
            "authors": ["[]"] * 9,
            "year": [2020, None, 2021, 2021, 2021, 2021, 2021, 2021, 2022],
            "supporting": [0, 1, None, 1, 1, 1, 1, 1, 1],
            "contradicting": [0, 1, 1, None, 1, 1, 1, 1, 1],
            "mentioning": [0, 1, 1, 1, None, 1, 1, 1, 1],
            "total": [None] + [3] * 8,
            "gender_blau": [0.0, 1.0, 1.0, 1.0, 1.0, None, 1.0, 1.0, 1.0],
            "ethnicity_blau": [0.0, 1.0, 1.0, 1.0, 1.0, 1.0, None, float("nan"), 0.5],
            "field_name": [None] + ["Psychology"] * 8,
            "domain_name": [None] + ["Social Sciences"] * 8,
            "author_count": [None] + [4] * 8,
            "author_count_source": [None] + ["authors"] * 8,
        })
        expected = study.take([0, 8]).select([
            "year", "supporting", "contradicting", "mentioning", "total",
            "gender_blau", "ethnicity_blau", "field_name", "domain_name", "author_count",
        ])
        with TemporaryDirectory() as directory:
            source = Path(directory) / "study_data.parquet"
            output = Path(directory) / "study_data_minified.parquet"
            pq.write_table(study, source)
            minify_study_data(source, output, batch_rows=3)
            self.assertTrue(pq.read_table(output).equals(expected))
            with self.assertRaises(FileExistsError):
                minify_study_data(source, output)
            self.assertEqual(set(Path(directory).iterdir()), {source, output})


class FindStudyOutliersTest(unittest.TestCase):
    def test_reports_every_flag_once_per_source_row(self):
        study = pa.table({
            "doi": ["10.1/example"] * 8,
            "year": [1800, 2026, 2027, 1799, None, 2026, 2026, 2026],
            "field_name": ["Psychology"] * 8,
            "author_count": [1, 1, 2, 2, 3, 3, 4, 100],
            "author_count_source": ["citations"] * 8,
            "supporting": [0, 0, 1, None, -1, 0, 0, 1],
            "contradicting": [0] * 8,
            "mentioning": [0] * 8,
            "total": [0, 0, 0, None, None, 0, 0, 1],
            "gender_blau": [None, None, 0.0, 1.0, None, float("nan"), 0.5, 0.5],
            "ethnicity_blau": [None, None, 1.0, 0.0, None, 0.5, 1.1, 0.5],
        })
        with TemporaryDirectory() as directory:
            source = Path(directory) / "study_data.parquet"
            output = Path(directory) / "study_data_outliers.parquet"
            pq.write_table(study, source)
            arguments = [
                "find_study_outliers", "--input", str(source), "--output", str(output),
                "--min-year", "1800", "--max-year", "2026", "--iqr-multiplier", "3",
            ]
            with patch("sys.argv", arguments):
                find_study_outliers.main()
            result = pq.read_table(output, columns=["source_row_number", "outlier_flags"])
            flags_by_row = {row["source_row_number"]: row["outlier_flags"] for row in result.to_pylist()}
            self.assertEqual(result.num_rows, 6)
            self.assertEqual(flags_by_row, {
                3: ["future_publication_year", "citation_class_exceeds_total"],
                4: ["early_publication_year"],
                5: ["negative_supporting"],
                6: ["invalid_gender_blau"],
                7: ["invalid_ethnicity_blau"],
                8: ["high_author_count"],
            })
            self.assertEqual(set(Path(directory).iterdir()), {source, output})


class MergeStudyDataTest(unittest.TestCase):
    def test_paper_merge_fills_citation_counts_and_uses_author_byline_fallback(self):
        matched = "10.1234/matched"
        variant = "https://doi.org/10.1234/MATCHED"
        missing_byline = "10.1234/missing-byline"
        citations = pa.table({
            "doi": [matched, variant, "10.1234/unmatched", None, "10.1234/no-array",
                    "10.1234/empty", missing_byline],
            "authors": ['[{"given":"Ada"},{}]', "[]", "[{", None, '{"given":"Ada"}', "[]", None],
            "year": [2020, 2021, 2022, 2023, 2024, 2025, 2026],
            "supporting": [2, None, None, 2, 0, None, None],
            "contradicting": [None, None, None, 0, None, None, None],
            "mentioning": [1, None, None, 0, None, None, None],
            "total": [3, None, None, 2, 7, None, None],
        })
        authors = pa.table({
            "doi": [matched, matched, matched, missing_byline],
            "author_position": [1, 2, 3, 1],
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
            authors_path = root / "authors.parquet"
            diversity_path = root / "diversity.parquet"
            fields_path = root / "fields.parquet"
            dictionary_path = root / "openalex_fields.csv"
            output = root / "study_data.parquet"
            pq.write_table(citations, citation_path)
            pq.write_table(authors, authors_path)
            pq.write_table(diversity, diversity_path)
            pq.write_table(fields, fields_path)
            dictionary_path.write_text(
                "field_id,field_name,domain_name\n32,Psychology,Social Sciences\n",
                encoding="utf-8",
            )
            merge_study_data(citation_path, diversity_path, fields_path, dictionary_path, output,
                             authors=authors_path, partitions=3, partitions_per_pass=1, threads=1)
            result = pq.read_table(output).sort_by("year")
            self.assertEqual(set(root.iterdir()), {
                citation_path, authors_path, diversity_path, fields_path, dictionary_path, output,
            })

            parallel = root / "parallel.parquet"
            scratch = root / "scratch"
            merge_study_data(citation_path, diversity_path, fields_path, dictionary_path, parallel,
                             authors=authors_path, partitions=3, partitions_per_pass=3,
                             threads=2, workers=2, scratch_dir=scratch)
            self.assertTrue(result.equals(pq.read_table(parallel).sort_by("year"), check_metadata=True))

            filtered_output = root / "with_authors.parquet"
            merge_study_data(citation_path, diversity_path, fields_path, dictionary_path, filtered_output,
                             authors=authors_path, partitions=3, partitions_per_pass=3,
                             threads=2, workers=2, scratch_dir=scratch, drop_no_authors=True)
            filtered = pq.read_table(filtered_output).sort_by("year")
            # Keep the citation byline and both fallback bylines. Drop the
            # empty array without a fallback and all unknown byline counts.
            self.assertTrue(filtered.equals(result.take([0, 1, 6])))
            self.assertEqual(filtered.schema.metadata[b"author_filter"], b"author_count > 0")
            self.assertEqual(list(scratch.iterdir()), [])
            self.assertEqual(set(root.iterdir()), {
                citation_path, authors_path, diversity_path, fields_path, dictionary_path,
                output, parallel, filtered_output, scratch,
            })

            screened_authors = root / "screened_authors.parquet"
            screened = root / "screened_study.parquet"
            exclusions = author_exclusion_path(screened_authors)
            author_metadata = {"author_exclusion_run": "fixture", "author_exclusion_rows": "1"}
            pq.write_table(authors.slice(3).replace_schema_metadata(author_metadata), screened_authors)
            pq.write_table(pa.table({"doi": [matched]}).replace_schema_metadata({
                "author_exclusion_run": "fixture",
            }), exclusions)
            merge_study_data(citation_path, diversity_path, fields_path, dictionary_path, screened,
                             authors=screened_authors, partitions=3, partitions_per_pass=3,
                             threads=2, workers=2, scratch_dir=scratch)
            # Both citation spellings are excluded, including the row with
            # a populated citation byline. The unmatched rows remain.
            screened_result = pq.read_table(screened).sort_by("year")
            self.assertTrue(screened_result.equals(result.slice(2)))
            self.assertEqual(screened_result.schema.metadata[b"author_exclusions_rows"], b"1")
            exclusions.unlink()
            with self.assertRaisesRegex(FileNotFoundError, "Missing excluded DOI list"):
                merge_study_data(citation_path, diversity_path, fields_path, dictionary_path,
                                 root / "missing_companion.parquet", authors=screened_authors)
            self.assertEqual(list(scratch.iterdir()), [])

        original_columns = ["doi", "authors", "year"]
        self.assertEqual(result.select(original_columns).to_pylist(), citations.select(original_columns).to_pylist())
        self.assertEqual(result.column_names, citations.column_names + [
            "gender_blau", "ethnicity_blau", "field_name", "domain_name", "author_count", "author_count_source",
        ])
        # Preserve partial counts and the all-null row for a DOI with another
        # observation. Fill all four columns for DOIs with no recorded counts.
        count_columns = ["supporting", "contradicting", "mentioning", "total"]
        self.assertEqual(result.select(count_columns).to_pydict(), {
            "supporting": [2, None, 0, 2, 0, 0, 0],
            "contradicting": [None, None, 0, 0, None, 0, 0],
            "mentioning": [1, None, 0, 0, None, 0, 0],
            "total": [3, None, 0, 2, 7, 0, 0],
        })
        self.assertEqual(result.column("gender_blau").to_pylist(), [1.0, 1.0] + [None] * 5)
        self.assertEqual(result.column("ethnicity_blau").to_pylist(), [None] * 7)
        self.assertEqual(result.column("field_name").to_pylist(), ["Psychology"] * 2 + [None] * 5)
        self.assertEqual(result.column("domain_name").to_pylist(), ["Social Sciences"] * 2 + [None] * 5)
        self.assertEqual(result.column("author_count").to_pylist(), [2, 3, None, None, None, 0, 1])
        self.assertEqual(result.column("author_count_source").to_pylist(),
                         ["citations", "authors", None, None, None, "citations", "authors"])
        self.assertEqual(result.schema.field("author_count").type, pa.int64())

    def test_paper_merge_rejects_duplicate_normalized_diversity_dois(self):
        """A paper must have a single diversity row after DOI normalization."""
        doi = "10.1234/missing-byline"
        citations = pa.table({
            "doi": ["10.1234/paper", doi], "authors": ["[]", "[]"],
            "supporting": [0, 0], "contradicting": [0, 0], "mentioning": [0, 0], "total": [0, 0],
        })
        authors = pa.table({"doi": [doi], "author_position": [1]})
        diversity = pa.table({
            "doi": [doi, f"https://doi.org/{doi.upper()}"],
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
            authors_path = root / "authors.parquet"
            diversity_path = root / "diversity.parquet"
            fields_path = root / "fields.parquet"
            dictionary_path = root / "openalex_fields.csv"
            output = root / "study_data.parquet"
            scratch = root / "scratch"
            pq.write_table(citations, citation_path)
            pq.write_table(authors, authors_path)
            pq.write_table(diversity, diversity_path)
            pq.write_table(fields, fields_path)
            dictionary_path.write_text(
                "field_id,field_name,domain_name\n32,Psychology,Social Sciences\n",
                encoding="utf-8",
            )

            with self.assertRaisesRegex(duckdb.InvalidInputException, "Duplicate DOI in diversity input"):
                merge_study_data(citation_path, diversity_path, fields_path, dictionary_path, output,
                                 authors=authors_path, partitions=3, partitions_per_pass=3,
                                 threads=2, workers=2, scratch_dir=scratch)

            self.assertEqual(set(root.iterdir()), {
                citation_path, authors_path, diversity_path, fields_path, dictionary_path, scratch,
            })
            self.assertEqual(list(scratch.iterdir()), [])
