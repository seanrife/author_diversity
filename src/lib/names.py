"""Split one personal byline at a time, keeping the evidence for the split."""

import re
from typing import Literal, NamedTuple
from unicodedata import category, normalize

# Accept extra periods and whitespace around initials (for example, V .A.
# and C.J.. J.). Treat two adjacent uppercase letters as possible initials
# for retrieval, even though some are complete names written in uppercase.
CASED_LETTER = r"[\p{Lu}\p{Ll}\p{Lt}]\p{M}*"
INITIAL_SEPARATOR = r"[.\s\p{Z}\-‐‑–]+"
TRAILING_PERIODS = r"(?:[\s\p{Z}]*\.)*"
INITIALS = (
    rf"(?:{CASED_LETTER}(?:{INITIAL_SEPARATOR}{CASED_LETTER})*"
    rf"|(?:\p{{Lu}}\p{{M}}*){{2}}){TRAILING_PERIODS}"
)


def register_name_macros(db):
    """Share DuckDB text cleaning and ORCID validation across the two exports."""
    db.execute(r"""
        CREATE TEMP MACRO tidy_text(value) AS
            nullif(trim(regexp_replace(nfc_normalize(value), '[\s\p{Z}]+', ' ', 'g')), '');
        CREATE TEMP MACRO clean_text(value) AS CASE WHEN json_type(value) = 'VARCHAR' THEN
            tidy_text(json_extract_string(value, '$'))
        END;
        CREATE TEMP MACRO orcid_digits(value) AS CASE
            WHEN regexp_full_match(value, '[0-9]{15}[0-9X]|([0-9]{4}-){3}[0-9]{3}[0-9X]')
            THEN replace(value, '-', '')
        END;
        CREATE TEMP MACRO orcid_text(value) AS
            regexp_replace(upper(tidy_text(value)), '^HTTPS?://ORCID\.ORG/', '');
        -- ISO 7064 MOD 11-2. Accumulate the first 15 digits, then check the
        -- final character. https://support.orcid.org/hc/en-us/articles/360006897674
        CREATE TEMP MACRO valid_checksum(digits) AS
            (12 - list_reduce(range(1, 16), lambda total, i:
                (total + cast(digits[i] AS BIGINT)) * 2, 0) % 11) % 11
            = CASE WHEN digits[16] = 'X' THEN 10 ELSE cast(digits[16] AS BIGINT) END;
        CREATE TEMP MACRO formatted_orcid(digits) AS
            substr(digits, 1, 4) || '-' || substr(digits, 5, 4) || '-' ||
            substr(digits, 9, 4) || '-' || substr(digits, 13, 4);
    """)


class NameSplit(NamedTuple):
    """Both name fields are None when the rule could not establish a split."""

    given: str | None
    family: str | None
    rule: str


# These particles can extend a family name once its position is known.
# They are not sufficient evidence of name order on their own.
_PARTICLES = {
    "al", "da", "das", "de", "del", "den", "der", "di", "do", "dos", "du",
    "el", "la", "le", "los", "st.", "ten", "ter", "van", "vom", "von",
}
_SUFFIX = re.compile(r"(?:,\s*| +)(?:Jr|Sr|II|III|IV)\.?(?=,|$)", re.IGNORECASE)
_INITIAL_SEPARATORS = re.compile(r"[. ‐‑–-]+")
# Restore just the missing boundary in a byline like V.V.Kubarev.
_ATTACHED_INITIALS = re.compile(r"(?<!\S)((?:[^\W\d_]\.)+)(?=[^\W\d_]{2,})")

# OpenAlex also contains affiliations and credentials in the byline fields.
# These are common warning signs in the export, not an organization classifier.
_ORGANIZATION_WORDS = {
    "consortium", "department", "facultad", "faculty", "group", "incorporated",
    "institut", "institute", "instituto", "institutul", "international", "journal",
    "laboratory", "ministry", "program", "society", "universidad", "universidade",
    "universitas", "universiti", "university", "институт", "университет", "університет",
}
_CREDENTIALS = {"dds", "dmd", "md", "mph", "msc", "pharmd", "phd", "scd"}

# Common two-word entries observed in the export that would otherwise look
# like personal names. Keep these exclusions explicit for review.
_NONPERSON_BYLINES = {
    "not available", "oxford analytica", "springer medizin", "the editors",
    "united nations", "world bank",
}


def _clean(text: str) -> str:
    """Normalize Unicode and whitespace while preserving case and punctuation."""
    return " ".join(normalize("NFC", text).split())


def _initials(text: str) -> bool:
    """Recognize separated initials, including forms such as A.B. and H.-J.

    A single uncased character can be a complete name. Two uppercase
    letters without separators can be a surname (e.g. LI). Neither is a
    reliable signal of order, even though we flag possible initials more
    broadly when deciding which DOIs to retrieve.
    """
    letters = _INITIAL_SEPARATORS.split(text.strip(". "))
    return all(len(c) == 1 and c.isalpha() and c.lower() != c.upper() for c in letters)


def _space_candidates(name: str, known_family: str):
    """Find possible boundaries in a name without a comma."""
    words = name.split()
    if known_family:
        # A citation surname may span several words, e.g. García Márquez.
        size = len(known_family.split())
        if size >= len(words):
            return
        start = len(words) - size
        end = size
    else:
        # Without a known boundary, keep adjacent particles with the surname.
        # Always leave at least one word for the given name.
        start = len(words) - 1
        while start > 1 and words[start - 1].casefold() in _PARTICLES:
            start -= 1
        end = 1
        while end < len(words) - 1 and words[end - 1].casefold() in _PARTICLES:
            end += 1

    yield "given_first", " ".join(words[:start]), " ".join(words[start:])
    yield "family_first", " ".join(words[end:]), " ".join(words[:end])


def _initial_rule(given: str, family: str, direction: str) -> str | None:
    """Look for evidence of a given name on just one side of the boundary."""
    if any(_initials(word) for word in family.split()):
        return None
    if _initials(given):
        # A degree after a full name can also look like initials.
        if direction == "family_first" and " " in family:
            if _INITIAL_SEPARATORS.sub("", given).upper() == "MD":
                return None
        return "initials"

    first, _, middle = given.partition(" ")
    # Some OpenAlex strings repeat a surname around the initials, as in
    # "Smirnov I.P. Smirnov". This is not reliable evidence of a given name.
    if first.casefold() == family.casefold():
        return None
    if middle and not _initials(first) and _initials(middle):
        return "middle_initial"
    # Accept "Smith, J. Robert". Before the comma an initial and a full word
    # can be a misplaced middle initial followed by a surname ("L. Kunz,
    # Joseph"). Leave that pattern for an explicit hint.
    if (direction == "family_first" and _initials(first) and middle.isalpha()
            and middle.casefold() not in _PARTICLES):
        return "first_initial"
    return None


def _can_use_comma_order(family: str, given: str) -> bool:
    """Limit the fallback to two plausible name parts after checking initials."""
    # Remaining initials on the left may indicate a misplaced middle initial
    # or two separate authors. A degree on the right can mimic a given name.
    if any(_initials(word) for word in family.split()):
        return False
    if _INITIAL_SEPARATORS.sub("", given).casefold() in _CREDENTIALS:
        return False
    for word in family.split() + given.split():
        if word.casefold() in _ORGANIZATION_WORDS or word.endswith("대학교"):
            return False
        # A given name can contain several words plus a middle initial.
        # Unresolved abbreviations such as "Lab." or "M.D." stay ambiguous.
        if word.casefold() == "st." or _initials(word):
            continue
        if not any(c.isalpha() for c in word):
            return False
        # Retain Unicode letters and combining marks across writing systems.
        for char in word:
            if not (char.isalpha() or category(char).startswith("M") or char in "'’‐‑–-·"):
                return False
    return True


def _full_word(word: str) -> bool:
    """Check one word for the unpunctuated two-word fallback."""
    if word.casefold() in _ORGANIZATION_WORDS or word.endswith("대학교"):
        return False
    if word.casefold() in _CREDENTIALS:
        return False

    # Match the two-or-more-letter criterion used to check name order.
    # Combining marks belong to the preceding letter. Two capitals alone
    # could be compact initials ("DJ Apple") or a surname ("Xiuqing HU").
    letters = 0
    for char in word:
        if char.isalpha():
            letters += 1
        elif not letters or not category(char).startswith("M"):
            return False
    return letters >= 2 and not (letters == 2 and word.isupper())


def split_author_name(
    full_name: str | None,
    *,
    known_family: str | None = None,
    order: Literal["given_first", "family_first"] | None = None,
) -> NameSplit:
    """Return (given, family, rule) for a single author, retaining middle names.

    Supply a known_family from the same author or an order established by
    the source. A supplied family must match a complete side of the comma
    or whole words at one end, ignoring case. Preserve the byline spelling.
    If both hints are supplied they must agree.

    Without hints, consider initials first. Then assume "family, given" for
    comma-separated names or "given family" for two unpunctuated full words.
    Both defaults have distinct rule labels. Longer names without a clear
    boundary stay unresolved. Keep the original byline for review of splits
    and omitted suffixes. No lookup files are required.
    """
    if order not in (None, "given_first", "family_first"):
        raise ValueError("order must be 'given_first', 'family_first', or None")
    name = _clean(full_name or "")
    if not name:
        return NameSplit(None, None, "missing")

    name = _SUFFIX.sub("", name)
    if name.count(",") > 1 or re.search(r"[\d;@&<>|/()\[\]*∗\uFFFD]", name):
        return NameSplit(None, None, "unsupported")
    has_comma = "," in name
    family_hint = _clean(known_family or "")
    if has_comma:
        left, right = (part.strip() for part in name.split(","))
        possible = [("given_first", left, right), ("family_first", right, left)]
    else:
        name = _ATTACHED_INITIALS.sub(r"\1 ", name)
        if " " not in name:
            return NameSplit(None, None, "no_boundary")
        possible = _space_candidates(name, family_hint)

    candidates = [
        (direction, given, family)
        for direction, given, family in possible
        if any(c.isalpha() for c in given) and any(c.isalpha() for c in family)
    ]
    if not candidates:
        return NameSplit(None, None, "no_boundary")

    if family_hint:
        candidates = [
            (direction, given, family) for direction, given, family in candidates
            if family.casefold() == family_hint.casefold()
        ]
        if not candidates:
            return NameSplit(None, None, "family_mismatch")
    if order:
        candidates = [candidate for candidate in candidates if candidate[0] == order]
        if not candidates:
            return NameSplit(None, None, "conflicting_hints")
    if family_hint or order:
        if len(candidates) != 1:
            return NameSplit(None, None, "ambiguous")
        direction, given, family = candidates[0]
        rule = "known_family" if family_hint else "explicit_order"
        if family_hint and order:
            rule = "known_family_and_order"
        return NameSplit(given, family, f"{rule}_{direction}")

    for direction, given, family in candidates:
        # "Swathi T" can have family name T. Trailing initials alone do
        # not justify reversing a byline without a comma.
        if direction == "family_first" and not has_comma:
            continue
        rule = _initial_rule(given, family, direction)
        if rule:
            return NameSplit(given, family, f"{rule}_{direction}")

    # In the October 2026 OpenAlex export, 272,030 of 273,650 raw bylines
    # with one comma and an unambiguous match to both structured citation
    # fields via ORCID were family-first. Flag this assumption separately
    # because the linked subset may differ from authors without ORCIDs.
    if has_comma and _can_use_comma_order(left, right):
        return NameSplit(right, left, "comma_family_first")

    # In the same ORCID-linked comparison, given-first order matched 97.09%
    # of two-word raw bylines and 99.62% of profile names. With more words,
    # even the correct order can put part of a surname in the given name.
    if not has_comma and name.count(" ") == 1 and name.casefold() not in _NONPERSON_BYLINES:
        first, second = name.split()
        if _full_word(first) and _full_word(second):
            return NameSplit(first, second, "two_word_given_first")

    return NameSplit(None, None, "ambiguous")
