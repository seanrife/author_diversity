"""Hand-checked cases for selecting DOIs that need more author data."""

from pathlib import Path
from tempfile import TemporaryDirectory
import json
import unittest

import pyarrow as pa
import pyarrow.parquet as pq

from src.list_dois_needing_author_data import DOI_SCHEMA, export_dois


class AuthorDataDoiListTest(unittest.TestCase):
    def test_export_selects_incomplete_bylines_and_deduplicates_dois(self):
        rows = [
            ("10.1234/empty", "[]"),
            ("10.1234/null", None),
            ("10.1234/json-null", "null"),
            ("10.1234/blank", "  "),
            ("10.1234/surname", '[{"family": "Brown"}]'),
            ("10.1234/blank-given", '[{"given": " ", "family": "Brown"}]'),
            ("10.1234/mixed", '[{"given": "Ada"}, {"given": "J.M.", "family": "Brown"}]'),
            ("10.1234/first", '[{"first": "A"}]'),
            ("10.1234/initials", '[{"given": "É.-J."}]'),
            ("10.1234/malformed", "{"),
            ("10.1234/wrong-shape", '{"given": "Ada"}'),
            ("10.1234/complete", '[{"given": "Ada B."}, {"given": "Li"}, {"given": "明"}]'),
            ("10.1234/complete-first", '[{"given": " ", "first": "John"}]'),
            (" HTTPS://DOI.ORG/10.1234/EMPTY ", '[{"given": "J"}]'),
            (None, "[]"),
        ]
        expected = {doi for doi, _ in rows[:11]}
        with TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "citations.parquet"
            output = root / "dois.parquet"
            pq.write_table(pa.table({
                "doi": [row[0] for row in rows],
                "authors": [row[1] for row in rows],
            }), source)
            export_dois(source, output, batch_rows=3)
            result = pq.read_table(output)
            self.assertEqual(set(root.iterdir()), {source, output})

        self.assertTrue(result.schema.equals(DOI_SCHEMA))
        self.assertCountEqual(result["doi"].to_pylist(), expected)

    def test_initials_with_extra_punctuation_or_two_uppercase_letters(self):
        flagged = ["V .A.", "C.J.. J.", "S..", "L . G.", "DW", "MD", "LI"]
        kept = ["Ada B.", "Li", "JOHN", "JRW", "明"]
        with TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "citations.parquet"
            output = root / "dois.parquet"
            dois = [f"10.1234/{index}" for index in range(len(flagged) + len(kept))]
            pq.write_table(pa.table({
                "doi": dois,
                "authors": [json.dumps([{"given": name}]) for name in flagged + kept],
            }), source)
            export_dois(source, output, batch_rows=3)
            self.assertCountEqual(pq.read_table(output)["doi"].to_pylist(), dois[:len(flagged)])
