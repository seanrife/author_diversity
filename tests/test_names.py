"""Hand-checked bylines, including formats sampled from the OpenAlex export."""

import unittest

from src.lib.names import NameSplit, split_author_name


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
