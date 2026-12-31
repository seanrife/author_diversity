"""Hand-checked bylines, including formats sampled from the OpenAlex export."""

import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import pyarrow as pa
import pyarrow.parquet as pq

from src.extract_orcids import OUTPUT_SCHEMA, extract_orcids
from src.lib.doi import author_exclusion_path
from src.lib.names import NameSplit, split_author_name
from src.merge_authors import Candidate, merge_authors, merge_byline, resolve_position


class AuthorNameTest(unittest.TestCase):
    def test_initials_preserve_spelling_and_punctuation(self):
        examples = [
            ("M. H. Duncan", "M. H.", "Duncan"),
            ("J.G KENNA", "J.G", "KENNA"),
            ("N Goeken", "N", "Goeken"),
            ("H.-J. Bücker-Nott", "H.-J.", "Bücker-Nott"),
            ("J.‐L. Faucheron", "J.‐L.", "Faucheron"),
            ("В.В. Арсланов", "В.В.", "Арсланов"),
            ("V.V.Kubarev", "V.V.", "Kubarev"),
            ("J. R.Smith", "J. R.", "Smith"),
            ("V .A. O’Neil", "V .A.", "O’Neil"),
            ("  E\u0301.\u2009J.\tGarci\u0301a  ", "É. J.", "García"),
            ("J.H. de Loo", "J.H.", "de Loo"),
            ("A. van den Berg", "A.", "van den Berg"),
            ("W. LI", "W.", "LI"),
            ("N.A., Dengis", "N.A.", "Dengis"),
        ]
        for text, given, family in examples:
            with self.subTest(text=text):
                self.assertEqual(split_author_name(text),
                                 NameSplit(given, family, "initials_given_first"))

    def test_initials_provide_evidence_of_order(self):
        examples = [
            ("Lifshits, M. L.", "M. L.", "Lifshits", "initials_family_first"),
            ("Zheng,P Y", "P Y", "Zheng", "initials_family_first"),
            ("García Márquez, G.", "G.", "García Márquez", "initials_family_first"),
            ("Henzinger, Thomas A", "Thomas A", "Henzinger", "middle_initial_family_first"),
            ("Rife, Sean C.", "Sean C.", "Rife", "middle_initial_family_first"),
            ("Thomas A., Henzinger", "Thomas A.", "Henzinger", "middle_initial_given_first"),
            ("Adriano P. de Lima", "Adriano P.", "de Lima", "middle_initial_given_first"),
            ("Jane M. K. Doe", "Jane M. K.", "Doe", "middle_initial_given_first"),
            ("Smith, J. Robert", "J. Robert", "Smith", "first_initial_family_first"),
            ("William G. Bagnuolo, Jr.", "William G.", "Bagnuolo", "middle_initial_given_first"),
            ("Blanchard Jr, Whitney J.", "Whitney J.", "Blanchard", "middle_initial_family_first"),
        ]
        for text, given, family, rule in examples:
            with self.subTest(text=text):
                self.assertEqual(split_author_name(text), (given, family, rule))

    def test_comma_defaults_to_family_first_for_full_names(self):
        examples = [
            ("Rife, Sean", "Sean", "Rife"),
            ("Beauval, Céline", "Céline", "Beauval"),
            ("Xinying, Chew", "Chew", "Xinying"),
            ("García Márquez, Gabriel José", "Gabriel José", "García Márquez"),
            ("Pérez, Juan Carlos A.", "Juan Carlos A.", "Pérez"),
            ("van den Berg,Roel", "Roel", "van den Berg"),
            ("O’Connor,  Anne-Marie", "Anne-Marie", "O’Connor"),
            ("왕, 민수", "민수", "왕"),
            ("Rife, Sean, Jr.", "Sean", "Rife"),
        ]
        for text, given, family in examples:
            with self.subTest(text=text):
                self.assertEqual(split_author_name(text), (given, family, "comma_family_first"))

    def test_comma_fallback_does_not_override_supplied_evidence(self):
        self.assertEqual(split_author_name("Sean, Rife", known_family="Rife"),
                         ("Sean", "Rife", "known_family_given_first"))
        self.assertEqual(split_author_name("Rife, Sean", known_family="Smith"),
                         (None, None, "family_mismatch"))
        self.assertEqual(split_author_name("Rife, Sean", known_family="Rife", order="given_first"),
                         (None, None, "conflicting_hints"))

    def test_two_full_words_default_to_given_first(self):
        examples = [
            ("Sean Rife", "Sean", "Rife"),
            ("Rife Sean", "Rife", "Sean"),
            ("Sean Rife, Jr.", "Sean", "Rife"),
            ("Chen Wei", "Chen", "Wei"),
            ("Jun Li", "Jun", "Li"),
            ("  Ce\u0301line\u2009Beauval  ", "Céline", "Beauval"),
            ("Анна\tПетрова", "Анна", "Петрова"),
            ("SEAN RIFE", "SEAN", "RIFE"),
        ]
        for text, given, family in examples:
            with self.subTest(text=text):
                self.assertEqual(split_author_name(text), (given, family, "two_word_given_first"))

    def test_two_word_default_respects_supplied_evidence(self):
        self.assertEqual(split_author_name("Rife Sean", known_family="Rife"),
                         ("Sean", "Rife", "known_family_family_first"))
        self.assertEqual(split_author_name("Rife Sean", order="family_first"),
                         ("Sean", "Rife", "explicit_order_family_first"))
        self.assertEqual(split_author_name("Sean Rife", known_family="Smith"),
                         (None, None, "family_mismatch"))

    def test_uncertain_order_stays_unresolved(self):
        for text in (
            "Sean Charles Rife", "李 明", "W. C. B.",
            "Xiuqing HU", "Rodgers DL", "DJ Apple", "Swathi T", "Manohin S. S.",
            "J. Robert Smith", "P. Gómez de Liaño", "Jane Doe, M.D.", "L. Kunz, Joseph",
            "Smirnov I.P. Smirnov", "Los Alamos Scientific Lab., N. Mex.",
            "Jane Doe, PhD", "A., B.", "University, Washington State",
            "대전대학교, 박사", "Ministry of Foreign Affairs, Nigeria",
            "World Bank", "NOT AVAILABLE", "Study Group", "Smith PhD",
        ):
            with self.subTest(text=text):
                self.assertEqual(split_author_name(text), (None, None, "ambiguous"))

    def test_explicit_order_with_or_without_comma(self):
        for text in ("Xinying, Chew", "Xinying Chew"):
            self.assertEqual(split_author_name(text, order="given_first"),
                             ("Xinying", "Chew", "explicit_order_given_first"))
        for text in ("van den Berg, Roel", "van den Berg Roel"):
            self.assertEqual(split_author_name(text, order="family_first"),
                             ("Roel", "van den Berg", "explicit_order_family_first"))
        self.assertEqual(split_author_name("Rodgers DL", order="family_first"),
                         ("DL", "Rodgers", "explicit_order_family_first"))
        self.assertEqual(split_author_name("J. Robert, Smith", order="given_first"),
                         ("J. Robert", "Smith", "explicit_order_given_first"))
        with self.assertRaises(ValueError):
            split_author_name("Chen Wei", order="unknown")

    def test_known_family_anchors_whole_words_and_preserves_input_spelling(self):
        for text in ("P. Gómez de Liaño", "P., Gómez de Liaño"):
            self.assertEqual(split_author_name(text, known_family="GÓMEZ DE LIAÑO"),
                             ("P.", "Gómez de Liaño", "known_family_given_first"))
        for text in ("Beauval, Céline", "Beauval Céline"):
            self.assertEqual(split_author_name(text, known_family="beauval"),
                             ("Céline", "Beauval", "known_family_family_first"))
        self.assertEqual(split_author_name("Swathi T", known_family="T"),
                         ("Swathi", "T", "known_family_given_first"))
        self.assertEqual(split_author_name("Li Ming Li", known_family="Li", order="family_first"),
                         ("Ming Li", "Li", "known_family_and_order_family_first"))

    def test_inconsistent_evidence_never_falls_back_to_a_guess(self):
        self.assertEqual(split_author_name("J. Blacksmith", known_family="Smith"),
                         (None, None, "family_mismatch"))
        self.assertEqual(split_author_name("Smith, J.", known_family="Smith", order="given_first"),
                         (None, None, "conflicting_hints"))
        self.assertEqual(split_author_name("Li Ming Li", known_family="Li"),
                         (None, None, "ambiguous"))

    def test_missing_incomplete_and_malformed_names(self):
        for text in (None, "", "\t  "):
            self.assertEqual(split_author_name(text), (None, None, "missing"))
        for text in ("E.S.", "Higgins", "闫泽兴", "Smith,", ", Smith", "..."):
            self.assertEqual(split_author_name(text), (None, None, "no_boundary"))
        for text in ("J. Smith; M. Jones", "A, B, C", "A. Smith (123)", "a@example.com",
                     "D. Nolib\uFFFD", "K. Chukavina*"):
            self.assertEqual(split_author_name(text), (None, None, "unsupported"))

    def test_orcid_export_uses_the_name_splitter_after_identity_checks(self):
        citation_id = "0000-0002-9193-0777"
        openalex_id = "0000-0002-1825-0097"
        other_id = "0000-0001-5109-3700"
        with TemporaryDirectory() as directory:
            source = Path(directory)
            citations = source / "citations.parquet"
            openalex = source / "openalex_authors.parquet"
            output = source / "orcids.parquet"
            pq.write_table(pa.table({"authors": [json.dumps([{
                "orcid": citation_id, "given": "Ada", "family": "Lovelace",
            }])]}), citations)
            pq.write_table(pa.table({
                "raw_author_name": [
                    "Lovelace Ada", "Rife, Sean", "Sean Rife", "Sean Rife", "Grace Brewster Hopper",
                ],
                "raw_orcid": [citation_id, openalex_id, openalex_id, openalex_id, other_id],
                "author_display_name": ["Lovelace Ada", "Sean Rife", "Jane Roe", "Sean Rife", None],
                "author_orcid": [citation_id, openalex_id, openalex_id, other_id, None],
            }), openalex)
            extract_orcids(citations, openalex, output, batch_rows=2, threads=1)
            table = pq.read_table(output)
            self.assertEqual(set(source.iterdir()), {citations, openalex, output})

        self.assertEqual(table.schema.remove_metadata(), OUTPUT_SCHEMA)
        self.assertEqual(table.num_rows, 10)
        rows = {
            (row["orcid"], row["name_source"], row["full_name"], row["orcid_disagreement"]): row
            for row in table.to_pylist()
        }

        def check_split(orcid, source, full_name, disagrees, expected):
            row = rows[orcid, source, full_name, disagrees]
            self.assertEqual((row["given"], row["surname"], row["name_split_rule"]), expected)

        check_split(citation_id, "citations", None, False, ("Ada", "Lovelace", None))
        check_split(citation_id, "openalex_raw", "Lovelace Ada", False,
                    ("Ada", "Lovelace", "known_family_family_first"))
        check_split(citation_id, "openalex_profile", "Lovelace Ada", False,
                    ("Ada", "Lovelace", "known_family_family_first"))
        check_split(openalex_id, "openalex_raw", "Rife, Sean", False,
                    ("Sean", "Rife", "comma_family_first"))
        check_split(openalex_id, "openalex_raw", "Sean Rife", False,
                    ("Sean", "Rife", "two_word_given_first"))
        check_split(openalex_id, "openalex_profile", "Jane Roe", False, (None, None, None))
        check_split(openalex_id, "openalex_raw", "Sean Rife", True, (None, None, None))
        check_split(other_id, "openalex_profile", "Sean Rife", True, (None, None, None))
        check_split(other_id, "openalex_raw", "Grace Brewster Hopper", False,
                    (None, None, "ambiguous"))


class AuthorMergeTest(unittest.TestCase):
    def test_shared_initials_do_not_transfer_a_conflicting_profile_id(self):
        citation = {"given": "Jane", "family": "Doe", "id": None}
        row = {"raw_name": "J. Doe", "profile_name": "John Doe",
               "raw_id": None, "profile_id": "0000-0002-1825-0097"}
        [(position, rule, resolved, shared_orcid_conflict)] = merge_byline([citation], [row], {})
        self.assertEqual((position, rule), (1, "unique_name"))
        self.assertEqual(resolved[:3], ("Jane", "Doe", None))
        self.assertTrue(resolved[-1])
        self.assertFalse(shared_orcid_conflict)

    def test_reordered_bylines_do_not_resolve_repeated_initials_by_position(self):
        citations = [{"given": "J.", "family": "Smith", "id": None},
                     {"given": "A.", "family": "Lovelace", "id": None},
                     {"given": "J.", "family": "Smith", "id": None}]
        byline = [{"raw_name": name, "profile_name": None, "raw_id": None, "profile_id": None}
                  for name in ["Ada Lovelace", "John Smith", "Jane Smith"]]
        entries = list(merge_byline(citations, byline, {}))
        self.assertEqual([(pos, rule, name[0]) for pos, rule, name, _ in entries],
                         [(1, "ambiguous", "J."), (2, "unique_name", "Ada"),
                          (3, "ambiguous", "J.")])

    def test_orcid_alternatives_depend_on_the_publication_name(self):
        identifier = "0000-0002-1825-0097"
        lookup = {identifier: [
            Candidate("John Paul", "Smith", "orcid.citations"),
            Candidate("Jane Marie", "Smith", "orcid.citations"),
            Candidate("John Peter", "Smith", "orcid.openalex_profile"),
        ]}
        citation = {"given": "J.P.", "family": "Smith", "id": identifier}
        resolved = resolve_position(citation, None, lookup)
        self.assertEqual(resolved, ("John Paul", "Smith", identifier, "orcid.citations",
                                    "citations", "citations", True))
        citation["given"] = "J."
        tied = resolve_position(citation, None, lookup)
        self.assertEqual(tied[0], "J.")
        self.assertTrue(tied[-1])

    def test_merge_preserves_author_positions_and_separate_sources(self):
        identifier = "0000-0002-1825-0097"
        other = "0000-0002-9193-0777"
        with TemporaryDirectory() as directory:
            root = Path(directory)
            citations = root / "citations.parquet"
            openalex = root / "openalex_authors.parquet"
            orcids = root / "orcids.parquet"
            output = root / "authors.parquet"
            pq.write_table(pa.table({
                "doi": ["https://doi.org/10.1/ABC", "10.1/abc", "10.1/empty", "10.1/cite",
                        "10.1/lookup", "10.1/neither", "10.1/complete-citation"],
                "authors": [
                    json.dumps([{"given": "S.", "family": "Rife"},
                                {"given": "A", "family": "Lovelace", "orcid": identifier}]),
                    "[]", None, '[{"first":"DW","last":"Li"},{}]',
                    json.dumps([{"given": "G.", "family": "Hopper", "orcid": other}]), "[]",
                    json.dumps([{"given": "Grace", "family": "Hopper", "orcid": other}]),
                ],
            }), citations)
            pq.write_table(pa.table({
                "doi": ["10.1/abc", "10.1/abc", "10.1/empty", "10.1/extra"],
                "author_position": [1, 2, 1, 1],
                "raw_author_name": ["Ada Lovelace", "S. Rife", "Rife, Sean", "Extra Person"],
                "author_display_name": ["Alan Turing", "Sean Rife", "Jane Doe", "Extra Person"],
                "raw_orcid": [identifier, None, None, None],
                "author_orcid": [other, None, other, None],
            }), openalex)
            pq.write_table(pa.table({
                "orcid": [other, other, other],
                "given": ["Grace", "Gloria", "George"],
                "surname": ["Hopper", "Wong", "Hopper"],
                "name_source": ["citations", "citations", "openalex_profile"],
                "orcid_disagreement": [False, False, False],
                "byline_compatible": [None, None, False],
            }), orcids)
            merge_authors(citations, openalex, orcids, output, partitions=3,
                          partitions_per_pass=1, threads=1, workers=1)
            result = pq.read_table(output)
            self.assertEqual(set(root.iterdir()), {citations, openalex, orcids, output, author_exclusion_path(output)})
            with self.assertRaises(FileExistsError):
                merge_authors(citations, openalex, orcids, output)

            # Stage both nonempty DOI buckets in one pass so both workers
            # contribute to the same single-file output.
            parallel_output = root / "parallel.parquet"
            scratch = root / "scratch"
            merge_authors(citations, openalex, orcids, parallel_output, partitions=3,
                          partitions_per_pass=3, threads=2, workers=2, scratch_dir=scratch)
            parallel = pq.read_table(parallel_output)
            keys = [("doi", "ascending"), ("author_position", "ascending")]
            self.assertTrue(result.sort_by(keys).equals(parallel.sort_by(keys), check_metadata=True))
            self.assertEqual(list(scratch.iterdir()), [])

            # A duplicate OpenAlex position aborts one worker while the
            # other has a valid partition ready to write.
            openalex_rows = pq.read_table(openalex)
            invalid_openalex = root / "duplicate_openalex.parquet"
            failed_output = root / "failed.parquet"
            pq.write_table(pa.concat_tables([openalex_rows, openalex_rows.slice(0, 1)]), invalid_openalex)
            with self.assertRaisesRegex(ValueError, "Duplicate or missing OpenAlex author position"):
                merge_authors(citations, invalid_openalex, orcids, failed_output, partitions=3,
                              partitions_per_pass=3, threads=2, workers=2, scratch_dir=scratch)
            self.assertEqual(list(scratch.iterdir()), [])
            self.assertEqual(set(root.iterdir()), {
                citations, openalex, invalid_openalex, orcids, output, parallel_output, scratch,
                author_exclusion_path(output), author_exclusion_path(parallel_output),
            })

        rows = {(row["doi"], row["author_position"]): row for row in result.to_pylist()}
        self.assertEqual(result.num_rows, 7)
        self.assertEqual(len(rows), 7)
        first = rows["10.1/abc", 1]
        self.assertEqual((first["given"], first["family"]), ("Sean", "Rife"))
        self.assertTrue(first["given_source"].startswith("openalex_profile."))
        self.assertEqual(first["family_source"], "citations")
        self.assertEqual(first["match_rule"], "unique_name")
        self.assertFalse(first["classification_blocked"])
        second = rows["10.1/abc", 2]
        self.assertEqual((second["given"], second["orcid"]), ("Ada", identifier))
        self.assertEqual(second["match_rule"], "orcid")
        self.assertTrue(second["conflict"])
        self.assertTrue(second["classification_blocked"])
        recovered = rows["10.1/empty", 1]
        self.assertEqual((recovered["given"], recovered["family"]), ("Sean", "Rife"))
        self.assertIsNone(recovered["orcid"])
        self.assertTrue(recovered["conflict"])
        self.assertTrue(recovered["classification_blocked"])
        self.assertFalse(rows["10.1/cite", 1]["name_complete"])
        self.assertIsNone(rows["10.1/cite", 2]["given"])
        expanded = rows["10.1/lookup", 1]
        self.assertEqual(expanded["given"], "Grace")
        self.assertTrue(expanded["name_complete"])
        self.assertTrue(expanded["conflict"])
        self.assertTrue(expanded["classification_blocked"])
        # The same ORCID disagreement is visible when the citation already
        # gives the full name. Neither component needed the disputed lookup.
        complete_citation = rows["10.1/complete-citation", 1]
        self.assertEqual((complete_citation["given"], complete_citation["family"]), ("Grace", "Hopper"))
        self.assertEqual((complete_citation["given_source"], complete_citation["family_source"]),
                         ("citations", "citations"))
        self.assertTrue(complete_citation["name_complete"])
        self.assertTrue(complete_citation["conflict"])
        self.assertFalse(complete_citation["classification_blocked"])
        self.assertTrue(pa.types.is_boolean(result.schema.field("name_complete").type))

    def test_merge_clears_invalid_names_without_dropping_byline_positions(self):
        citation_examples = [
            (("Jane", "."), ("Jane", None), "invalid_family", False),
            (("J�ne", "Doe"), (None, "Doe"), "invalid_given", False),
            (("null", "123"), (None, None), "invalid_given_and_family", False),
            (("jane@example.com", "Doe"), (None, "Doe"), "invalid_given", False),
            (("American Library", "Association"), (None, None), "non_person_byline", False),
            (("The", "Editors"), (None, None), "non_person_byline", False),
            (("小春", "佐藤"), ("小春", "佐藤"), None, True),
            (("Amélie", "D’Arcy-Smith"), ("Amélie", "D’Arcy-Smith"), None, True),
            (("Na", "Li"), ("Na", "Li"), None, True),
            (("J.", "Doe"), ("J.", "Doe"), None, False),
        ]
        citation_doi = "10.1234/citation"
        openalex_doi = "10.1234/openalex"
        orcid_doi = "10.1234/orcid"
        identifier = "0000-0002-1825-0097"
        with TemporaryDirectory() as directory:
            root = Path(directory)
            citations = root / "citations.parquet"
            openalex = root / "openalex_authors.parquet"
            orcids = root / "orcids.parquet"
            output = root / "authors.parquet"
            pq.write_table(pa.table({
                "doi": [citation_doi, openalex_doi, orcid_doi],
                "authors": [
                    json.dumps([{"given": given, "family": family}
                                for (given, family), _, _, _ in citation_examples]),
                    "[]",
                    json.dumps([{"family": "Doe", "orcid": identifier}]),
                ],
            }), citations)
            pq.write_table(pa.table({
                "doi": [openalex_doi],
                "author_position": [1],
                "raw_author_name": ["The Publisher"],
                "author_display_name": ["The Publisher"],
                "raw_orcid": pa.array([None], type=pa.string()),
                "author_orcid": pa.array([None], type=pa.string()),
            }), openalex)
            pq.write_table(pa.table({
                "orcid": [identifier],
                "given": ["Unknown"],
                "surname": ["Doe"],
                "name_source": ["citations"],
                "orcid_disagreement": [False],
                "byline_compatible": pa.array([None], type=pa.bool_()),
            }), orcids)
            merge_authors(citations, openalex, orcids, output, partitions=3,
                          partitions_per_pass=1, threads=1)
            result = pq.read_table(output)

        self.assertEqual(result.num_rows, len(citation_examples) + 2)
        rows = {(row["doi"], row["author_position"]): row for row in result.to_pylist()}
        for position, (_, expected_name, issue, complete) in enumerate(citation_examples, start=1):
            with self.subTest(position=position):
                row = rows[citation_doi, position]
                self.assertEqual((row["given"], row["family"]), expected_name)
                self.assertEqual(row["name_quality_issue"], issue)
                self.assertEqual(row["name_complete"], complete)
                self.assertEqual(row["given_source"], "citations" if expected_name[0] else None)
                self.assertEqual(row["family_source"], "citations" if expected_name[1] else None)

        openalex_row = rows[openalex_doi, 1]
        self.assertEqual(openalex_row["match_rule"], "openalex_byline")
        self.assertEqual(openalex_row["name_quality_issue"], "non_person_byline")
        self.assertIsNone(openalex_row["given"])
        self.assertIsNone(openalex_row["family"])
        self.assertFalse(openalex_row["name_complete"])

        orcid_row = rows[orcid_doi, 1]
        self.assertEqual(orcid_row["orcid"], identifier)
        self.assertEqual(orcid_row["family"], "Doe")
        self.assertEqual(orcid_row["name_quality_issue"], "invalid_given")
        self.assertIsNone(orcid_row["given_source"])
        self.assertIsNone(orcid_row["given"])
        self.assertFalse(orcid_row["name_complete"])

    def test_merge_deduplicates_compatible_names_and_preserves_disputed_orcids(self):
        repeated = "0000-0002-1825-0097"
        partial = "0000-0002-9193-0777"
        disputed = "0000-0001-5109-3700"
        citation_doi, openalex_doi = "10.1/abc", "10.1/empty"
        byline = [
            {"given": "J.", "family": "Doe", "orcid": repeated},
            {"given": "Jane", "family": "Doe", "orcid": repeated},
            {"given": "Ada", "family": "Lovelace"},
            {"given": "Ada", "family": "Lovelace"},
            {"given": "Nan�y", "family": "Li", "orcid": partial},
            {"given": "N.", "family": "Li", "orcid": partial},
            {"given": "Asha", "family": "Rao", "orcid": disputed},
            {"given": "M.", "family": "Patel", "orcid": disputed},
        ]
        with TemporaryDirectory() as directory:
            root = Path(directory)
            citations = root / "citations.parquet"
            openalex = root / "openalex_authors.parquet"
            orcids = root / "orcids.parquet"
            serial = root / "serial.parquet"
            parallel = root / "parallel.parquet"
            pq.write_table(pa.table({
                "doi": [citation_doi, openalex_doi],
                "authors": [json.dumps(byline), "[]"],
            }), citations)
            pq.write_table(pa.table({
                "doi": [openalex_doi] * 3,
                "author_position": [1, 2, 3],
                "raw_author_name": ["Jane Doe", "Janet Doe", "J. Doe"],
                "author_display_name": ["Jane Doe", "Janet Doe", "J. Doe"],
                "raw_orcid": [repeated] * 3,
                "author_orcid": [repeated] * 3,
            }), openalex)
            pq.write_table(pa.Table.from_pylist([
                {"orcid": disputed, "given": "Meera", "surname": "Patel",
                 "name_source": "citations", "orcid_disagreement": False},
                {"orcid": repeated, "given": "Jane", "surname": "Doe",
                 "name_source": "citations", "orcid_disagreement": False},
            ], schema=OUTPUT_SCHEMA), orcids)
            merge_authors(citations, openalex, orcids, serial, partitions=3,
                          partitions_per_pass=1, workers=1, threads=1, seed=42)
            merge_authors(citations, openalex, orcids, parallel, partitions=3,
                          partitions_per_pass=3, workers=2, threads=2, seed=42)
            result = pq.read_table(parallel)
            keys = [("doi", "ascending"), ("author_position", "ascending")]
            self.assertTrue(result.sort_by(keys).equals(pq.read_table(serial).sort_by(keys), check_metadata=True))
            self.assertEqual(set(root.iterdir()), {
                citations, openalex, orcids, serial, parallel,
                author_exclusion_path(serial), author_exclusion_path(parallel),
            })

        rows = {(row["doi"], row["author_position"]): row for row in result.to_pylist()}
        self.assertEqual(result.num_rows, 9)
        self.assertEqual({pos for (paper, pos) in rows if paper == citation_doi}, {2, 3, 4, 6, 7, 8})
        self.assertTrue(rows[citation_doi, 2]["name_complete"])
        self.assertEqual(rows[citation_doi, 2]["orcid"], repeated)
        self.assertFalse(rows[citation_doi, 2]["shared_orcid_conflict"])
        self.assertIsNone(rows[citation_doi, 3]["orcid"])
        self.assertIsNone(rows[citation_doi, 4]["orcid"])
        self.assertEqual(rows[citation_doi, 6]["given"], "N.")
        self.assertEqual(rows[citation_doi, 7]["given"], "Asha")
        self.assertFalse(rows[citation_doi, 7]["classification_blocked"])
        self.assertEqual(rows[citation_doi, 8]["given"], "M.")
        self.assertEqual(rows[citation_doi, 8]["given_source"], "citations")
        self.assertEqual(rows[openalex_doi, 3]["given"], "J.")
        for paper, pos, identifier in [
            (citation_doi, 7, disputed), (citation_doi, 8, disputed),
            (openalex_doi, 1, repeated), (openalex_doi, 2, repeated), (openalex_doi, 3, repeated),
        ]:
            row = rows[paper, pos]
            self.assertEqual(row["orcid"], identifier)
            self.assertTrue(row["conflict"])
            self.assertTrue(row["shared_orcid_conflict"])
        self.assertEqual(result.schema.metadata[b"orcid_deduplication_seed"], b"42")

    def test_merge_excludes_dois_with_three_consecutive_identical_names_without_orcids(self):
        same = {"given": "Ada", "family": "Lovelace"}
        other = {"given": "Grace", "family": "Hopper", "orcid": "0000-0002-1825-0097"}
        citation_bylines = {
            # A repeated ORCID elsewhere on the same DOI must not be counted
            # as an additional removal after the whole byline is excluded.
            "10.1/citation-repeat": [same, same, same, other, other],
            "10.1/openalex-repeat": [],
            "10.1/separated": [same, same, other, same],
            "10.1/orcid-in-run": [same, dict(same, orcid=other["orcid"]), same],
            "10.1/different-case": [same, dict(same, given="ada"), same],
            "10.1/unnamed": [{}, {}, {}],
        }
        with TemporaryDirectory() as directory:
            root = Path(directory)
            citations = root / "citations.parquet"
            openalex = root / "openalex_authors.parquet"
            orcids = root / "orcids.parquet"
            output = root / "authors.parquet"
            pq.write_table(pa.table({
                "doi": list(citation_bylines),
                "authors": [json.dumps(byline) for byline in citation_bylines.values()],
            }), citations)
            pq.write_table(pa.table({
                "doi": ["10.1/openalex-repeat"] * 4,
                "author_position": [1, 2, 3, 4],
                "raw_author_name": ["Grace Hopper", "Ada Lovelace", "Ada Lovelace", "Ada Lovelace"],
                "author_display_name": pa.nulls(4, type=pa.string()),
                "raw_orcid": pa.nulls(4, type=pa.string()),
                "author_orcid": pa.nulls(4, type=pa.string()),
            }), openalex)
            pq.write_table(pa.Table.from_batches([], schema=OUTPUT_SCHEMA), orcids)
            merge_authors(citations, openalex, orcids, output, partitions=3, partitions_per_pass=3,
                          workers=2, threads=2)
            result = pq.read_table(output, columns=["doi", "author_position"])
            exclusions = author_exclusion_path(output)
            self.assertEqual(sorted(pq.read_table(exclusions)["doi"].to_pylist()),
                             ["10.1/citation-repeat", "10.1/openalex-repeat"])
            self.assertEqual(pq.read_metadata(output).metadata[b"author_exclusion_run"],
                             pq.read_metadata(exclusions).metadata[b"author_exclusion_run"])

        expected = {
            "10.1/separated": [1, 2, 3, 4],
            "10.1/orcid-in-run": [1, 2, 3],
            "10.1/different-case": [1, 2, 3],
            "10.1/unnamed": [1, 2, 3],
        }
        self.assertEqual(result.num_rows, sum(map(len, expected.values())))
        self.assertEqual(set(result["doi"].to_pylist()), set(expected))
        for doi, positions in expected.items():
            actual = [row["author_position"] for row in result.to_pylist() if row["doi"] == doi]
            self.assertEqual(sorted(actual), positions)
