"""Build authors.parquet from citation, OpenAlex and ORCID name observations.

Run with poetry run python src/merge_authors.py. Positions are one-based.
The citation DOI defines the study population. Use its byline when present
and the OpenAlex byline when the citation byline is empty or unreadable.
An empty byline in both inputs contributes zero positions.

Each pass stages a disjoint range of normalized DOI buckets once. Workers
resolve separate buckets and write temporary Parquet files. The main
process copies their rows into the final file in bucket order.
Keep the evidence for given and family names separately because an expanded
given name and a publication surname often come from different observations.
Retain conflicts for review. A conflict blocks classification unless both
components of a complete name came directly from the citation byline.
Screen the selected names before measuring completeness. Clear malformed
components and non-person names while retaining their byline positions.
Exclude a DOI with three adjacent identical screened names without ORCIDs.
Collapse repeated ORCIDs within a DOI only when all positions have
compatible, independently supported names. Preserve disputed positions
and suppress name enrichment through their shared ID. After screening,
prefer fuller names and break ties using a seeded random rank.
"""

import argparse
from collections import Counter, defaultdict, deque
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from functools import lru_cache
from itertools import combinations
from multiprocessing import get_context
from pathlib import Path
import re
from tempfile import TemporaryDirectory
from unicodedata import normalize
from uuid import uuid4

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

if __package__:
    from .lib import doi, duckdb_batches, names
else:
    from lib import doi, duckdb_batches, names


DEFAULT_ORCID_SEED = 29867
EXCLUDED_DOI_SCHEMA = pa.schema([("doi", pa.string())])

OUTPUT_SCHEMA = pa.schema([
    ("doi", pa.string()),
    ("author_position", pa.int64()),
    ("given", pa.string()),
    ("family", pa.string()),
    ("orcid", pa.string()),
    ("name_complete", pa.bool_()),
    ("given_source", pa.string()),
    ("family_source", pa.string()),
    ("orcid_source", pa.string()),
    ("match_rule", pa.string()),
    ("conflict", pa.bool_()),
    ("classification_blocked", pa.bool_()),
    ("name_quality_issue", pa.string()),
    ("shared_orcid_conflict", pa.bool_()),
])


@dataclass(frozen=True, slots=True)
class Candidate:
    given: str | None
    family: str | None
    source: str


@lru_cache(maxsize=65_536)
def key(text):
    """Ignore case, accent, separator and punctuation variants for comparison only."""
    return "".join(c for c in normalize("NFD", (text or "").casefold()) if c.isalnum())


@lru_cache(maxsize=65_536)
def given_parts(text):
    """Separate first and middle names, treating compact capitals as possible initials."""
    if not text:
        return ()
    compact = text.rstrip(". ")
    if len(compact) == 2 and compact.isalpha() and compact.isupper():
        return tuple(compact.casefold())
    return tuple(key(word) for word in re.split(r"[.\s‐‑–-]+", text) if key(word))


def abbreviated(text):
    """Mirror the coverage report's treatment of initials, including DW and D.W."""
    return not text or all(len(part) == 1 and part.lower() != part.upper()
                           for part in given_parts(text))


def compatible(a, b):
    """Check observed components. Allow missing middle names and initial expansion."""
    if a.family and b.family and key(a.family) != key(b.family):
        return False
    if not a.given or not b.given or key(a.given) == key(b.given):
        return True
    for left, right in zip(given_parts(a.given), given_parts(b.given)):
        if left != right and not (left[0] == right[0] and min(len(left), len(right)) == 1):
            return False
    return True


def improves_given(current, observed):
    """Keep a full publication given name. Otherwise expand compatible initials."""
    if not observed:
        return False
    if not current:
        return True
    return abbreviated(current) and (
        not abbreviated(observed) or len(key(observed)) > len(key(current))
    )


@lru_cache(maxsize=65_536)
def parse_name(text, source, family=None):
    """Use the byline spelling and retain the rule that established its boundary."""
    split = names.split_author_name(text, known_family=family)
    if split.family is None:
        return None
    return Candidate(split.given, split.family, f"{source}.{split.rule}")


def publication_names(row, family=None):
    """Try a citation surname first, then use one OpenAlex name to clarify the other."""
    raw = parse_name(row["raw_name"], "openalex_raw", family)
    profile = parse_name(row["profile_name"], "openalex_profile", family)
    if not family:
        if raw and not profile:
            profile = parse_name(row["profile_name"], "openalex_profile", raw.family)
        elif profile and not raw:
            raw = parse_name(row["raw_name"], "openalex_raw", profile.family)
    return raw, profile


def align(citations, byline):
    """Match each OpenAlex position at most once, even for reordered bylines.

    Reserve unique identifier matches before matching compatible surnames
    and initials. A blank position may borrow the corresponding entry only
    when both lists have the same length and the other matches preserve order.
    """
    matches = {}
    available = set(range(len(byline)))
    by_id = defaultdict(list)
    by_family = defaultdict(list)
    unsplit = defaultdict(set)
    for index, row in enumerate(byline):
        # A profile ID attached to a contradictory display name must not
        # reserve the publication position before we can compare surnames.
        identifier = row["raw_id"]
        if not identifier and (not row["raw"] or not row["profile"]
                               or compatible(row["raw"], row["profile"])):
            identifier = row["profile_id"]
        if identifier:
            by_id[identifier].append(index)
        candidate = row["raw"] or row["profile"]
        if candidate:
            by_family[key(candidate.family)].append(index)
        elif text := row["raw_name"] or row["profile_name"]:
            # Try a structured citation surname on an unsplit name such as
            # John Paul Smith. Index just the boundary words to keep large
            # bylines from requiring every possible pairwise comparison.
            words = text.split()
            unsplit[key(words[0])].add(index)
            unsplit[key(words[-1])].add(index)

    def reserve(options, rule):
        # Both directions must identify one author. A shared surname alone
        # cannot decide which of two otherwise indistinguishable authors fits.
        uses = Counter(index for choices in options.values() for index in choices)
        for position, choices in options.items():
            if len(choices) == 1 and uses[choices[0]] == 1:
                matches[position] = (choices[0], rule)
                available.remove(choices[0])

    id_options = {i: by_id[c["id"]] for i, c in enumerate(citations) if c["id"]}
    reserve(id_options, "orcid")
    options = {}
    for i, citation in enumerate(citations):
        if i in matches or not citation["family"]:
            continue
        anchor = Candidate(citation["given"], citation["family"], "citations")
        choices = []
        for j in by_family[key(anchor.family)]:
            row = byline[j]
            if j in available and compatible(anchor, row["raw"] or row["profile"]):
                choices.append(j)
        if unsplit:
            words = anchor.family.split()
            possible = unsplit.get(key(words[0]), set()) | unsplit.get(key(words[-1]), set())
            for j in possible & available:
                raw, profile = publication_names(byline[j], anchor.family)
                candidate = raw or profile
                if candidate and compatible(anchor, candidate):
                    choices.append(j)
        options[i] = choices
    reserve(options, "unique_name")

    same_order = len(citations) == len(byline) and all(
        i == j for i, (j, _) in matches.items()
    )
    # Do not assign a disputed row to a blank position, even when the
    # surrounding positions line up. Flag ambiguity on reordered lists too.
    disputed = set()
    for i in range(len(citations)):
        if i in matches:
            continue
        choices = id_options.get(i, []) + options.get(i, [])
        if choices:
            matches[i] = (None, "ambiguous")
            disputed.update(choices)
    if same_order:
        for i in available:
            if i not in matches:
                matches[i] = (None, "ambiguous") if i in disputed else (i, "position")
    return matches


def resolve_position(citation, row, lookup, *, allow_orcid_hint=True):
    """Return name fields, sources and an audit flag for one author.

    Direct publication evidence takes precedence. A raw OpenAlex byline can
    fill a gap if it agrees with the citation. An incompatible profile cannot
    supply a name or an identifier. A valid citation ORCID wins an ID dispute.
    """
    anchor = Candidate(citation.get("given"), citation.get("family"), "citations")
    identifier = citation.get("id")
    id_source = "citations" if identifier else None
    given_source = "citations" if anchor.given else None
    family_source = "citations" if anchor.family else None
    conflict = False
    if row:
        raw, profile = row["raw"], row["profile"]
        if anchor.family and (not raw or not profile or
                              key(raw.family) != key(anchor.family) or
                              key(profile.family) != key(anchor.family)):
            # A hint can recover a compound surname or correct an apparent
            # reversal. A different unhinted family must still pass comparison.
            hinted_raw, hinted_profile = publication_names(row, anchor.family)
            raw = hinted_raw or raw
            profile = hinted_profile or profile

        raw_id, profile_id = row["raw_id"], row["profile_id"]

        # A structured surname linked to the publication ID can establish
        # the boundary of an otherwise ambiguous multi-word byline.
        hint_id = identifier or raw_id or profile_id
        if allow_orcid_hint and not anchor.family and hint_id and (not raw or not profile):
            families = {c.family for c in lookup.get(hint_id, ()) if c.family}
            if len(families) == 1:
                hinted_raw, hinted_profile = publication_names(row, families.pop())
                raw = raw or hinted_raw
                profile = profile or hinted_profile

        if raw_id and profile_id and raw_id != profile_id:
            conflict = True
            profile = profile_id = None

        if not profile and row["raw_name"] and row["profile_name"]:
            # Do not import an ID solely from an unparseable display name
            # that differs from the recorded publication name.
            if key(row["raw_name"]) != key(row["profile_name"]):
                conflict = True
                profile_id = None

        # A single surname or an unsplit byline may still corroborate the
        # profile. Never expand a different publication name through its ID.
        if row["raw_name"] and not raw and profile:
            raw_key = key(row["raw_name"])
            if raw_key not in (key(profile.family), key(row["profile_name"])):
                profile = profile_id = None
                conflict = True
        if raw and profile and not compatible(raw, profile):
            conflict = True
            if compatible(anchor, profile) and not compatible(anchor, raw):
                raw = raw_id = None
            else:
                profile = profile_id = None
        if profile and not compatible(anchor, profile):
            # E.g. J. Doe matches both Jane and John. A Jane Doe citation
            # rules out the John Doe profile, including its ORCID.
            conflict = True
            profile = profile_id = None

        oa_id = raw_id or profile_id
        byline = raw or profile
        if identifier and oa_id and identifier != oa_id:
            conflict = True
        elif byline and not compatible(anchor, byline):
            conflict = True
        else:
            if not identifier and oa_id:
                identifier = oa_id
                id_source = "openalex_raw" if raw_id else "openalex_profile"
            # Publication evidence wins ties. A profile may expand the
            # remaining initials only if it also fits the citation fields.
            for candidate in (raw, profile):
                if not candidate:
                    continue
                if not compatible(anchor, candidate):
                    conflict = True
                    continue
                given, family = anchor.given, anchor.family
                if not family:
                    family, family_source = candidate.family, candidate.source
                if improves_given(given, candidate.given):
                    given, given_source = candidate.given, candidate.source
                anchor = Candidate(given, family, candidate.source)

    # Resolve variants against this position's evidence. Repeated observations
    # of the same spelling carry no extra weight.
    alternatives = lookup.get(identifier, ())
    supported = [candidate for candidate in alternatives if compatible(anchor, candidate)]
    conflict |= len(supported) != len(alternatives)
    given, family = anchor.given, anchor.family
    families = [candidate for candidate in supported if candidate.family]
    if not family and families:
        conflict |= len({key(candidate.family) for candidate in families}) > 1
        # Prefer a single publication surname over a conflicting profile.
        preferred = [c for c in families if c.source != "orcid.openalex_profile"] or families
        if len({key(c.family) for c in preferred}) == 1:
            family, family_source = preferred[0].family, preferred[0].source
            supported = [c for c in supported if not c.family or key(c.family) == key(family)]

    # Prefer a complete form over initials. Match all shared given and
    # middle tokens, so "J. P." can distinguish John Paul from Jane Marie.
    choices = [candidate for candidate in supported if candidate.given]
    if choices:
        full = [c for c in choices if not abbreviated(c.given)]
        preferred = full or choices
        preferred = [c for c in preferred if c.source != "orcid.openalex_profile"] or preferred
        best = max(preferred, key=lambda c: (len(given_parts(c.given)), len(key(c.given))))
        proposed = Candidate(best.given, None, best.source)
        if any(not compatible(proposed, other) for other in choices):
            conflict = True
        # If even the preferred source has two incompatible expansions,
        # retain the original initials instead of choosing by file order.
        if improves_given(given, best.given) and all(compatible(proposed, c) for c in preferred):
            given, given_source = best.given, best.source

    return given, family, identifier, given_source, family_source, id_source, conflict


def merge_byline(citations, byline, lookup):
    """Produce one record per selected position, retaining incomplete entries."""
    for row in byline:
        row["raw"], row["profile"] = publication_names(row)
    positions = []
    if citations:
        matches = align(citations, byline) if byline else {}
        for i, citation in enumerate(citations):
            index, rule = matches.get(i, (None, "citation_only"))
            row = byline[index] if index is not None else None
            positions.append((i + 1, rule, citation, row))
    else:
        positions = [(row["pos"], "openalex_byline", {}, row) for row in byline]

    # Count possible IDs once per selected position. A citation ID takes
    # precedence over either OpenAlex ID on the same position.
    identifier_counts = Counter()
    possible_ids = []
    for _, _, citation, row in positions:
        if identifier := citation.get("id"):
            identifiers = {identifier}
        else:
            identifiers = {row["raw_id"], row["profile_id"]} - {None} if row else set()
        possible_ids.append(identifiers)
        identifier_counts.update(identifiers)
    repeated = {identifier for identifier, count in identifier_counts.items() if count > 1}
    if not repeated:
        for pos, rule, citation, row in positions:
            yield pos, rule, resolve_position(citation, row, lookup), False
        return

    # Establish the selected IDs and names before any ORCID lookup. Using the
    # lookup first could make two entries look like the same person.
    independent = [resolve_position(citation, row, {}) for _, _, citation, row in positions]
    observations = defaultdict(list)
    for given, family, identifier, *_ in independent:
        if identifier in repeated:
            observations[identifier].append(Candidate(given, family, "byline"))
    disputed = set()
    for identifier, group in observations.items():
        if len(group) < 2:
            continue
        # Pairwise checks prevent an initial or a missing field from linking
        # incompatible names such as Jane Doe and John Doe via J. Doe.
        distinct = set(group)
        if any(not (key(name.given) or key(name.family)) for name in distinct) or any(
            not ((key(left.given) and key(right.given)) or (key(left.family) and key(right.family)))
            or not compatible(left, right)
            for left, right in combinations(distinct, 2)
        ):
            disputed.add(identifier)

    for (pos, rule, citation, row), baseline, identifiers in zip(positions, independent, possible_ids, strict=True):
        if baseline[2] in disputed:
            yield pos, rule, baseline, True
        else:
            # Keep the byline-derived ID assignment stable during enrichment
            # for possible repeats. Lookup variants can still fill name gaps.
            resolved = resolve_position(citation, row, lookup, allow_orcid_hint=identifiers.isdisjoint(repeated))
            yield pos, rule, resolved, False


def register_macros(db, partitions, seed=DEFAULT_ORCID_SEED):
    """Register DOI, ORCID and name quality rules used by the merge."""
    doi.register_doi_macros(db, partitions)
    names.register_name_macros(db)
    db.execute("SET VARIABLE initials_pattern = ?", [names.INITIALS])
    db.execute("SET VARIABLE orcid_deduplication_seed = ?", [seed])
    # Use explicit non-person bylines and organization terms. Avoid
    # restricting names to a script or treating common names such as Na
    # as placeholders after a case conversion.
    db.execute("SET VARIABLE nonperson_bylines = ?", [sorted(names.NONPERSON_BYLINES | {
        "editorial board", "editorial staff", "et al", "the author", "the authors",
        "the editor", "the publisher", "the publishers",
    })])
    db.execute(r"""
        CREATE TEMP MACRO checked_id(value) AS CASE
            WHEN value IS NOT NULL AND valid_checksum(value) THEN formatted_orcid(value)
        END;
        CREATE TEMP MACRO complete_name(first_name, last_name) AS (
            first_name IS NOT NULL AND last_name IS NOT NULL
            AND NOT regexp_full_match(first_name, getvariable('initials_pattern'))
        );
        CREATE TEMP MACRO invalid_name_component(value) AS (
            value IS NOT NULL AND (
                NOT regexp_matches(value, '\p{L}')
                OR regexp_matches(lower(value), '[�@<>;|]|https?://|www\.')
                OR trim(lower(value), ' .') IN (
                    'anonymous', 'n/a', 'no author', 'not applicable', 'not available',
                    'not provided', 'not specified', 'null', 'unavailable', 'unknown'
                )
            )
        );
        CREATE TEMP MACRO nonperson_byline(full_name) AS (
            list_contains(getvariable('nonperson_bylines'), trim(lower(full_name), ' .'))
            OR regexp_matches(
                lower(full_name),
                '(?:^|[^\p{L}\p{M}])(?:association|collaboration|consortium|department|'
                || 'institute|research group|study group|task force|university|working group)'
                || '(?:$|[^\p{L}\p{M}])'
            )
        );
        CREATE TEMP MACRO screen_author_names(source_table) AS TABLE
            WITH checked AS (
                SELECT *,
                       invalid_name_component(given) AS invalid_given,
                       invalid_name_component(family) AS invalid_family,
                       nonperson_byline(concat_ws(' ', given, family)) AS nonperson
                FROM query_table(source_table)
            )
            SELECT doi, author_position, orcid, orcid_source, match_rule, conflict, shared_orcid_conflict,
                   CASE WHEN NOT (nonperson OR invalid_given) THEN given END AS given,
                   CASE WHEN NOT (nonperson OR invalid_family) THEN family END AS family,
                   CASE WHEN NOT (nonperson OR invalid_given) THEN given_source END AS given_source,
                   CASE WHEN NOT (nonperson OR invalid_family) THEN family_source END AS family_source,
                   CASE WHEN nonperson THEN 'non_person_byline'
                        WHEN invalid_given AND invalid_family THEN 'invalid_given_and_family'
                        WHEN invalid_given THEN 'invalid_given'
                        WHEN invalid_family THEN 'invalid_family'
                   END AS name_quality_issue
            FROM checked;
    """)


def stage_pass(db, citations, openalex, scratch, disk_paths):
    """Partition the two byline inputs by the same normalized DOI hash.

    DuckDB streams the local Parquet row groups through COPY. Staging only
    the current range of buckets trades additional scans for lower disk use.
    """
    for source, label, columns in (
        (citations, "citations", "authors"),
        (openalex, "openalex",
         "author_position, raw_author_name, author_display_name, raw_orcid, author_orcid"),
    ):
        print(f"Partitioning {source}.", flush=True)
        duckdb_batches.check_disk_space(*disk_paths)
        db.execute(f"""
            COPY (
                SELECT doi_key, doi_bucket(doi_key) AS bucket, {columns}
                FROM (
                    SELECT normalize_doi(doi) AS doi_key, {columns}
                    FROM read_parquet($source)
                )
                WHERE doi_key IS NOT NULL AND in_pass(doi_bucket(doi_key))
            ) TO $destination (FORMAT PARQUET, COMPRESSION ZSTD, PARTITION_BY (bucket))
        """, {"source": str(source), "destination": str(scratch / label)})


def prepare_papers(db, citation_files, openalex_files):
    """Materialize one row per study DOI with two ordered arrays.

    For duplicate normalized citation DOIs, prefer the longest byline,
    breaking ties by JSON text for reproducibility. Never concatenate two
    versions of the same byline. Preserve null elements as empty positions.
    """
    db.execute("""
        CREATE TEMP TABLE citations AS
        WITH parsed AS (
            SELECT doi_key, authors, try_cast(authors AS JSON) AS byline
            FROM read_parquet(?, hive_partitioning = false)
        ), selected AS (
            SELECT doi_key, byline, count(*) OVER (PARTITION BY doi_key) AS copies
            FROM parsed
            QUALIFY row_number() OVER (
                PARTITION BY doi_key
                ORDER BY json_array_length(byline) DESC NULLS LAST, authors NULLS LAST
            ) = 1
        ), structured AS (
            SELECT doi_key, copies, json_transform(
                CASE WHEN json_type(byline) = 'ARRAY' THEN byline END,
                '[{"given":"JSON","first":"JSON","family":"JSON",
                   "surname":"JSON","last":"JSON","orcid":"JSON"}]'
            ) AS authors
            FROM selected
        ), cleaned AS (
            SELECT doi_key, copies, list_transform(authors, lambda a: struct_pack(
                given := coalesce(clean_text(a.given), clean_text(a.first)),
                family := coalesce(clean_text(a.family), clean_text(a.surname), clean_text(a.last)),
                digits := orcid_digits(orcid_text(clean_text(a.orcid)))
            )) AS authors
            FROM structured
        )
        SELECT doi_key, copies, list_transform(authors, lambda a: struct_pack(
            given := a.given, family := a.family, id := checked_id(a.digits)
        )) AS cited
        FROM cleaned
    """, [citation_files])
    if openalex_files:
        db.execute("""
            CREATE TEMP TABLE oa AS
            WITH cleaned AS (
                SELECT doi_key, author_position AS pos, tidy_text(raw_author_name) AS raw_name,
                       tidy_text(author_display_name) AS profile_name,
                       orcid_digits(orcid_text(raw_orcid)) AS raw_digits,
                       orcid_digits(orcid_text(author_orcid)) AS profile_digits
                FROM read_parquet(?, hive_partitioning = false)
                SEMI JOIN citations USING (doi_key)
            )
            SELECT doi_key, pos, raw_name, profile_name,
                   checked_id(raw_digits) AS raw_id, checked_id(profile_digits) AS profile_id
            FROM cleaned
        """, [openalex_files])
    else:
        db.execute("""
            CREATE TEMP TABLE oa (doi_key VARCHAR, pos BIGINT, raw_name VARCHAR,
                                  profile_name VARCHAR, raw_id VARCHAR, profile_id VARCHAR)
        """)
    invalid = db.execute("""
        SELECT doi_key FROM oa GROUP BY doi_key
        HAVING min(pos) <> 1 OR max(pos) <> count(*) OR count(DISTINCT pos) <> count(*)
        LIMIT 1
    """).fetchall()
    if invalid:
        raise ValueError(f"Duplicate or missing OpenAlex author position for {invalid[0][0]}")
    db.execute("""
        CREATE TEMP TABLE papers AS
        WITH bylines AS (
            SELECT doi_key, list(struct_pack(
                pos := pos, raw_name := raw_name, profile_name := profile_name,
                raw_id := raw_id, profile_id := profile_id
            ) ORDER BY pos) AS oa_authors
            FROM oa GROUP BY doi_key
        )
        SELECT doi_key, copies, cited, oa_authors,
               coalesce(nullif(len(cited), 0), len(oa_authors), 0) AS positions,
               -- Complete names with an ORCID still need a conflict check.
               oa_authors IS NOT NULL OR
                   coalesce(len(list_filter(cited, lambda a: a.id IS NOT NULL)), 0) > 0 AS needs_merge
        FROM citations LEFT JOIN bylines USING (doi_key)
    """)
    db.execute("DROP TABLE citations")
    db.execute("DROP TABLE oa")


def load_variants(db, orcids):
    """Read eligible structured ORCID candidates only for this bucket.

    The conflict flag describes the entire ID. Retain its alternatives for
    per-position checks. Records rejected by extract_orcids identity checks
    cannot re-enter through the lookup. Repeated observations carry no votes.
    """
    db.execute("""
        CREATE TEMP TABLE wanted AS
        WITH ids AS (
            SELECT unnest(list_transform(cited, lambda a: a.id)) AS id FROM papers WHERE needs_merge
            UNION ALL
            SELECT unnest(list_transform(oa_authors, lambda a: a.raw_id)) FROM papers
            UNION ALL
            SELECT unnest(list_transform(oa_authors, lambda a: a.profile_id)) FROM papers
        )
        SELECT DISTINCT id AS orcid FROM ids WHERE id IS NOT NULL
    """)
    lookup = defaultdict(list)
    records = db.execute("""
        SELECT DISTINCT orcid, tidy_text(given) AS first_name, tidy_text(surname) AS family,
               name_source
        FROM read_parquet(?) SEMI JOIN wanted USING (orcid)
        WHERE NOT orcid_disagreement
          AND (name_source <> 'openalex_profile' OR byline_compatible)
          AND (given IS NOT NULL OR surname IS NOT NULL)
        ORDER BY orcid, name_source, first_name, family
    """, [str(orcids)])
    while batch := records.fetchmany(32_768):
        for identifier, given, family, source in batch:
            lookup[identifier].append(Candidate(given, family, "orcid." + source))
    db.execute("DROP TABLE wanted")
    return lookup


def stage_merged(db, path, lookup, disk_paths):
    """Stream the bylines needing Python comparisons into a temporary Parquet."""
    schema = pa.schema([
        field for field in OUTPUT_SCHEMA
        if field.name not in ("name_complete", "classification_blocked", "name_quality_issue")
    ])
    records = db.execute("SELECT doi_key, cited, oa_authors FROM papers WHERE needs_merge")
    rows = []
    with pq.ParquetWriter(path, schema, compression="zstd") as writer:
        while batch := records.fetchmany(4096):
            for paper, cited, byline in batch:
                for pos, rule, resolved, shared_orcid_conflict in merge_byline(cited or [], byline or [], lookup):
                    given, family, identifier, given_source, family_source, id_source, conflict = resolved
                    rows.append({
                        "doi": paper, "author_position": pos, "given": given,
                        "family": family, "orcid": identifier, "given_source": given_source,
                        "family_source": family_source, "orcid_source": id_source, "match_rule": rule,
                        "conflict": conflict or shared_orcid_conflict or rule == "ambiguous",
                        "shared_orcid_conflict": shared_orcid_conflict,
                    })
                    if len(rows) >= 65_536:
                        duckdb_batches.check_disk_space(*disk_paths)
                        writer.write_table(pa.Table.from_pylist(rows, schema=schema))
                        rows.clear()
        if rows:
            writer.write_table(pa.Table.from_pylist(rows, schema=schema))


def find_repeated_name_bylines(db):
    """Stage whole DOIs to exclude, using original positions before ORCID deduplication."""
    db.execute("""
        CREATE TEMP TABLE repeated_name_dois AS
        WITH name_runs AS (
            SELECT doi, author_position - lag(author_position, 2) OVER (
                PARTITION BY doi, given, family ORDER BY author_position
            ) AS position_span
            FROM screen_author_names('selected_positions')
            SEMI JOIN (SELECT doi_key AS doi FROM papers WHERE positions >= 3) USING (doi)
            WHERE orcid IS NULL AND (given IS NOT NULL OR family IS NOT NULL)
        )
        SELECT DISTINCT doi FROM name_runs WHERE position_span = 2
    """).fetchall()
    # With unique positions, a span of two means three consecutive original
    # positions shared the exact name and all three lacked an ORCID.
    return db.execute("""
        SELECT count(*), coalesce(sum(papers.positions), 0)
        FROM papers JOIN repeated_name_dois ON papers.doi_key = repeated_name_dois.doi
    """).fetchall()[0]


def find_orcid_duplicates(db):
    """Rank only repeated ORCIDs whose positions have independent name support."""
    # A position with an ORCID always passes through stage_merged. The fast
    # path for citation bylines without enrichment has no ORCID to compare.
    db.execute("""
        CREATE TEMP TABLE repeated_orcids AS
        SELECT doi, orcid, count(*) AS positions
        FROM enriched_positions ANTI JOIN repeated_name_dois USING (doi)
        WHERE orcid IS NOT NULL AND NOT shared_orcid_conflict
        GROUP BY doi, orcid
        HAVING count(*) > 1
    """).fetchall()
    [(removed, affected_dois)] = db.execute("""
        SELECT coalesce(sum(positions - 1), 0), count(DISTINCT doi)
        FROM repeated_orcids
    """).fetchall()

    # Rank only duplicates and apply the same name screen as the final writer.
    # The seeded hash orders equal names independently of row or worker order.
    db.execute("""
        CREATE TEMP TABLE orcid_positions_to_remove AS
        WITH candidates AS (
            SELECT a.* FROM enriched_positions a SEMI JOIN repeated_orcids USING (doi, orcid)
            WHERE NOT a.shared_orcid_conflict
        )
        SELECT doi, author_position
        FROM screen_author_names('candidates')
        QUALIFY row_number() OVER (
            PARTITION BY doi, orcid
            ORDER BY complete_name(given, family) DESC,
                     ((given IS NOT NULL)::INTEGER + (family IS NOT NULL)::INTEGER) DESC,
                     hash(getvariable('orcid_deduplication_seed')::BIGINT, doi, orcid, author_position),
                     author_position
        ) > 1
    """).fetchall()
    db.execute("DROP TABLE repeated_orcids")
    return removed, affected_dois


def write_bucket(db, writer, orcids, scratch, disk_paths, exclusion_part):
    """Validate, deduplicate, and write the selected positions for this bucket."""
    counts = Counter()
    papers, inputs, expected, empty, replaced = db.execute("""
        SELECT count(*), sum(copies), sum(positions), countif(positions = 0),
               countif(coalesce(len(cited), 0) = 0 AND positions > 0)
        FROM papers
    """).fetchall()[0]
    counts.update(papers=papers, inputs=inputs, empty=empty, replaced=replaced)
    path = scratch / "merged.parquet"
    stage_merged(db, path, load_variants(db, orcids), disk_paths)

    # Each paper must have exactly its selected set of positions 1..N.
    # A full join catches both lost papers and unexpected extra keys.
    invalid = db.execute("""
        WITH actual AS (
            SELECT doi AS doi_key, count(*) AS n, count(DISTINCT author_position) AS distinct_n,
                   min(author_position) AS first_pos, max(author_position) AS last_pos
            FROM read_parquet(?) GROUP BY doi
        ), expected AS (SELECT doi_key, positions FROM papers WHERE needs_merge)
        SELECT doi_key FROM expected FULL OUTER JOIN actual USING (doi_key)
        WHERE positions IS NULL OR n IS NULL OR positions <> n OR n <> distinct_n
           OR first_pos <> 1 OR last_pos <> n
        LIMIT 1
    """, [str(path)]).fetchall()
    if invalid:
        raise ValueError(f"Author positions do not reconcile for {invalid[0][0]}")
    # Pass bylines without enrichment directly through DuckDB. Screen all
    # selected names together for both the exclusion check and final export.
    db.read_parquet(str(path)).create_view("enriched_positions")
    db.execute("""
        CREATE TEMP VIEW selected_positions AS
        WITH direct AS (
            SELECT doi_key, unnest(cited) AS author,
                   generate_subscripts(cited, 1) AS pos
            FROM papers WHERE NOT needs_merge
        )
        SELECT doi_key AS doi, pos AS author_position, author.given AS given,
               author.family AS family, author.id AS orcid,
               CASE WHEN author.given IS NOT NULL THEN 'citations' END AS given_source,
               CASE WHEN author.family IS NOT NULL THEN 'citations' END AS family_source,
               CASE WHEN author.id IS NOT NULL THEN 'citations' END AS orcid_source,
               'citation_only' AS match_rule, false AS conflict, false AS shared_orcid_conflict
        FROM direct
        UNION ALL BY NAME
        SELECT * FROM enriched_positions
    """).fetchall()
    excluded_dois, excluded_positions = find_repeated_name_bylines(db)
    counts.update(repeated_name_dois=excluded_dois, repeated_name_positions=excluded_positions)
    if excluded_dois:
        duckdb_batches.check_disk_space(*disk_paths)
        db.execute("""
            COPY (SELECT doi FROM repeated_name_dois ORDER BY doi)
            TO ? (FORMAT PARQUET, COMPRESSION ZSTD)
        """, [str(exclusion_part)]).fetchall()
    removed, affected_dois = find_orcid_duplicates(db)
    counts.update(duplicate_orcid_positions=removed, duplicate_orcid_dois=affected_dois)

    with db.sql("""
        SELECT doi, author_position, given, family, orcid,
               complete_name(given, family) AS name_complete,
               given_source, family_source, orcid_source, match_rule, conflict,
               -- Conflicting enrichment cannot invalidate a complete name
               -- whose two components came from the citation byline.
               conflict AND NOT (
                   name_complete
                   AND given_source IS NOT DISTINCT FROM 'citations'
                   AND family_source IS NOT DISTINCT FROM 'citations'
               ) AS classification_blocked,
               name_quality_issue, shared_orcid_conflict
        FROM screen_author_names('selected_positions')
        ANTI JOIN repeated_name_dois USING (doi)
        ANTI JOIN orcid_positions_to_remove USING (doi, author_position)
    """).to_arrow_reader(65_536) as reader:
        for batch in reader:
            duckdb_batches.check_disk_space(*disk_paths)
            writer.write_batch(batch)
            counts["written"] += batch.num_rows
            counts["complete"] += batch.column("name_complete").true_count
            counts["conflicts"] += batch.column("conflict").true_count
            counts["blocked_conflicts"] += batch.column("classification_blocked").true_count
            counts["shared_orcid_conflicts"] += batch.column("shared_orcid_conflict").true_count
            counts["screened_names"] += batch.num_rows - batch.column("name_quality_issue").null_count
    if counts["written"] + excluded_positions + removed != expected:
        raise ValueError("Output, excluded bylines, and ORCID removals do not reconcile with byline lengths")
    db.execute("DROP VIEW selected_positions")
    db.execute("DROP VIEW enriched_positions")
    path.unlink()
    db.execute("DROP TABLE repeated_name_dois")
    db.execute("DROP TABLE orcid_positions_to_remove")
    db.execute("DROP TABLE papers")
    return counts


def output_schema(citations, openalex, orcids, seed=DEFAULT_ORCID_SEED):
    """Validate the input columns and document the study choices in the footer."""
    metadata = {
        "row_grain": "Normalized citation DOI and one-based author position",
        "positions": "Citation byline when populated, otherwise OpenAlex",
        "completeness": "Both fields populated and given name beyond initials",
        "initials_pattern": names.INITIALS,
        "derivation": "Component source, with split rule for direct OpenAlex names",
        "conflict": "Contradictory name or ID evidence encountered during resolution",
        "classification_blocked": "Conflict unless both components of a complete name came from citations",
        "name_quality_issue": "Malformed selected name components or a non-person byline cleared after selection",
        "repeated_name_doi_filter": (
            "Exclude a DOI if three consecutive original positions share the same screened given and "
            "family values, with at least one populated component and no accepted ORCID on any of the three."
        ),
        "orcid_deduplication_rule": (
            "Collapse only groups with mutually compatible names and shared name evidence. "
            "Prefer complete names, then populated components, "
            "then seeded DuckDB hash. Preserve original positions."
        ),
        "shared_orcid_conflict": (
            "Repeated ORCID with incompatible or insufficient independent name evidence. "
            "Preserve all positions and skip lookup-based name enrichment through this ORCID."
        ),
        "orcid_deduplication_seed": str(seed),
        "orcid_deduplication_duckdb_version": duckdb.__version__,
    }
    inputs = [
        ("citations", citations, ["doi", "authors"]),
        ("openalex", openalex, ["doi", "raw_author_name", "author_display_name",
                                "raw_orcid", "author_orcid", "author_position"]),
        ("orcids", orcids, ["orcid", "given", "surname", "name_source",
                            "orcid_disagreement", "byline_compatible"]),
    ]
    for label, path, columns in inputs:
        with pq.ParquetFile(path) as source:
            schema = source.schema_arrow
            for column in columns:
                if column not in schema.names:
                    raise ValueError(f"Missing {column} in {path}")
                dtype = schema.field(column).type
                if column == "author_position":
                    valid = pa.types.is_integer(dtype)
                elif column in ("orcid_disagreement", "byline_compatible"):
                    valid = pa.types.is_boolean(dtype)
                else:
                    valid = pa.types.is_string(dtype) or pa.types.is_large_string(dtype)
                if not valid:
                    raise ValueError(f"Unexpected type {dtype} for {column} in {path}")
            metadata[label + "_input"] = str(path)
            metadata[label + "_rows"] = str(source.metadata.num_rows)
            snapshot = (schema.metadata or {}).get(b"openalex_snapshot_date")
            if snapshot:
                metadata[label + "_snapshot_date"] = snapshot.decode()
    return OUTPUT_SCHEMA.with_metadata(metadata)


def write_staged_partition(db, writer, index, staged, scratch, orcids, disk_paths):
    """Read, resolve, and release the staged files for one DOI partition."""
    folder = f"bucket={index}"
    citation_files = sorted((staged / "citations" / folder).glob("*.parquet"))
    openalex_files = sorted((staged / "openalex" / folder).glob("*.parquet"))
    duckdb_batches.check_disk_space(*disk_paths)
    prepare_papers(db, list(map(str, citation_files)), list(map(str, openalex_files)))
    for path in citation_files + openalex_files:
        path.unlink()
    return write_bucket(db, writer, orcids, scratch, disk_paths, staged / f"excluded-{index}.parquet")


def write_partition_file(index, staged, orcids, schema, partitions, disk_paths, memory_limit, threads, seed):
    """Resolve a partition in a worker with its own DuckDB and scratch space."""
    with TemporaryDirectory(dir=staged, prefix=f"worker-{index}-") as directory, duckdb.connect() as db:
        scratch = Path(directory)
        duckdb_batches.configure_connection(db, scratch, memory_limit, threads)
        register_macros(db, partitions, seed)
        part = staged / f"resolved-{index}.parquet"
        with pq.ParquetWriter(part, schema, compression="zstd") as writer:
            return write_staged_partition(db, writer, index, staged, scratch, orcids, disk_paths)


def write_parallel_pass(writer, schema, indices, staged, orcids, partitions,
                        disk_paths, memory_limit, threads, workers, seed):
    """Combine worker files in bucket order and keep only a few on disk at once."""
    counts = Counter()
    pending = deque()

    def collect(index, future):
        part_counts = future.result()
        part = staged / f"resolved-{index}.parquet"
        with pq.ParquetFile(part) as source:
            if (source.metadata.num_rows != part_counts["written"]
                    or not source.schema_arrow.equals(schema, check_metadata=True)):
                raise ValueError(f"Unexpected author output count or schema for partition {index + 1}")
            for batch in source.iter_batches(batch_size=65_536, use_threads=False):
                duckdb_batches.check_disk_space(*disk_paths)
                writer.write_batch(batch)
        part.unlink()
        counts.update(part_counts)
        print(f"Partition {index + 1} finished. Wrote {part_counts['written']:,} positions.", flush=True)

    # Spawn workers so they open their own DuckDB and Arrow state. The pool
    # finishes before the caller removes the pass directory, even on failure.
    with ProcessPoolExecutor(max_workers=workers, mp_context=get_context("spawn")) as pool:
        for index in indices:
            if len(pending) == workers:
                collect(*pending.popleft())
            future = pool.submit(write_partition_file, index, staged, orcids, schema,
                                 partitions, disk_paths, memory_limit, threads, seed)
            pending.append((index, future))
        while pending:
            collect(*pending.popleft())
    return counts


def merge_authors(citations, openalex, orcids, output, *, partitions=256,
                  partitions_per_pass=32, threads=4, memory_limit="4GB", scratch_dir=None,
                  workers=2, seed=DEFAULT_ORCID_SEED):
    """Publish merged positions and their companion DOI exclusions."""
    if min(partitions, partitions_per_pass, threads, workers) < 1:
        raise ValueError("Partition counts, threads, and workers must be positive")
    if not -(2**63) <= seed < 2**63:
        raise ValueError("Seed must fit in a signed 64-bit integer")
    exclusions = doi.author_exclusion_path(output)
    for destination in (output, exclusions):
        if destination.exists():
            raise FileExistsError(f"Output already exists at {destination}. Choose a new --output path.")
    schema = output_schema(citations, openalex, orcids, seed)
    output.parent.mkdir(parents=True, exist_ok=True)
    scratch_parent = scratch_dir or output.parent
    scratch_parent.mkdir(parents=True, exist_ok=True)
    disk_paths = (output.parent, scratch_parent)
    duckdb_batches.check_disk_space(*disk_paths)
    counts = Counter()
    with TemporaryDirectory(dir=output.parent) as staging:
        partial = Path(staging) / "authors.parquet"
        partial_exclusions = Path(staging) / "excluded_dois.parquet"
        # The shared run ID detects a companion file copied from another run.
        run_metadata = {"author_exclusion_run": uuid4().hex}
        with (
            pq.ParquetWriter(partial, schema, compression="zstd") as writer,
            pq.ParquetWriter(partial_exclusions, EXCLUDED_DOI_SCHEMA, compression="zstd") as exclusion_writer,
        ):
            for first in range(0, partitions, partitions_per_pass):
                end = min(first + partitions_per_pass, partitions)
                print(f"Processing DOI partitions {first + 1}–{end} of {partitions}.", flush=True)
                with TemporaryDirectory(dir=scratch_parent) as directory:
                    scratch = Path(directory)
                    with duckdb.connect() as db:
                        duckdb_batches.configure_pass(db, scratch, first, end, memory_limit, threads)
                        register_macros(db, partitions, seed)
                        if first == 0:
                            expected_inputs, = db.execute("""
                                SELECT count(*) FROM read_parquet(?) WHERE normalize_doi(doi) IS NOT NULL
                            """, [str(citations)]).fetchall()[0]
                        stage_pass(db, citations, openalex, scratch, disk_paths)
                        indices = []
                        for index in range(first, end):
                            folder = f"bucket={index}"
                            if any((scratch / "citations" / folder).glob("*.parquet")):
                                indices.append(index)
                            else:
                                for path in (scratch / "openalex" / folder).glob("*.parquet"):
                                    path.unlink()
                        active_workers = min(workers, len(indices))
                        if active_workers <= 1:
                            # A serial run can write straight to the final
                            # writer without making a partition output file.
                            for index in indices:
                                part_counts = write_staged_partition(
                                    db, writer, index, scratch, scratch, orcids, disk_paths
                                )
                                counts.update(part_counts)
                                print(f"Partition {index + 1} finished. "
                                      f"Wrote {part_counts['written']:,} positions.", flush=True)
                        else:
                            [(memory_bytes,)] = db.execute(
                                "SELECT try(parse_formatted_bytes(?))", [memory_limit]
                            ).fetchall()
                    if active_workers > 1:
                        # Close the staging connection before workers use
                        # the shared DuckDB thread and memory budgets.
                        worker_memory = (f"{memory_bytes // active_workers}B"
                                         if memory_bytes is not None else memory_limit)
                        worker_threads = max(1, threads // active_workers)
                        print(f"Resolving {len(indices):,} partitions with {active_workers} workers "
                              f"using {worker_threads} DuckDB threads and a {worker_memory} "
                              "DuckDB memory limit each.", flush=True)
                        counts.update(write_parallel_pass(
                            writer, schema, indices, scratch, orcids, partitions,
                            disk_paths, worker_memory, worker_threads, active_workers, seed
                        ))
                    for index in indices:
                        part = scratch / f"excluded-{index}.parquet"
                        if part.exists():
                            with pq.ParquetFile(part) as source:
                                for batch in source.iter_batches(batch_size=65_536):
                                    duckdb_batches.check_disk_space(*disk_paths)
                                    # DuckDB may mark the partition's DOI column as non-nullable.
                                    exclusion_writer.write_batch(batch.cast(EXCLUDED_DOI_SCHEMA))
                            part.unlink()
            writer.add_key_value_metadata({
                **run_metadata, "author_exclusion_rows": str(counts["repeated_name_dois"]),
            })
            exclusion_writer.add_key_value_metadata(run_metadata)
        if counts["inputs"] != expected_inputs:
            raise ValueError("Staged DOI counts differ from the citation rows with nonblank DOIs")
        with pq.ParquetFile(partial) as result:
            if (result.metadata.num_rows != counts["written"] or
                    not result.schema_arrow.equals(schema, check_metadata=True)):
                raise ValueError("Unexpected author output count or schema")
        with pq.ParquetFile(partial_exclusions) as result:
            if (result.metadata.num_rows != counts["repeated_name_dois"]
                    or not result.schema_arrow.equals(EXCLUDED_DOI_SCHEMA)):
                raise ValueError("Unexpected excluded DOI output count or schema")
        exclusions.hardlink_to(partial_exclusions)
        try:
            output.hardlink_to(partial)
        except BaseException:
            exclusions.unlink()
            raise
    print(f"Wrote {counts['written']:,} positions to {output}. "
          f"{counts['complete']:,} complete names, {counts['conflicts']:,} flagged conflicts. "
          f"{counts['conflicts'] - counts['blocked_conflicts']:,} conflicts had complete citation names. "
          f"Cleared malformed or non-person names at {counts['screened_names']:,} positions. "
          f"Excluded {counts['repeated_name_dois']:,} DOIs with consecutive repeated names "
          f"and no ORCIDs on those positions, dropping {counts['repeated_name_positions']:,} positions. "
          f"Removed {counts['duplicate_orcid_positions']:,} repeated ORCID positions "
          f"on {counts['duplicate_orcid_dois']:,} DOIs. "
          f"Kept {counts['shared_orcid_conflicts']:,} positions with a disputed shared ORCID. "
          f"Of {counts['papers']:,} DOIs, {counts['replaced']:,} used OpenAlex bylines and "
          f"{counts['empty']:,} had no positions. Collapsed "
          f"{counts['inputs'] - counts['papers']:,} duplicate citation rows.", flush=True)
    print(f"Wrote the excluded DOI list to {exclusions}.", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--citations", type=Path, default=Path("inputs/citations.parquet"))
    parser.add_argument("--openalex", type=Path, default=Path("outputs/openalex_authors.parquet"))
    parser.add_argument("--orcids", type=Path, default=Path("outputs/orcids.parquet"))
    parser.add_argument("--output", type=Path, default=Path("outputs/authors.parquet"))
    parser.add_argument("--partitions", type=int, default=256)
    parser.add_argument("--partitions-per-pass", type=int, default=32,
                        help="Lower this to reduce scratch use at the cost of more input scans")
    parser.add_argument("--workers", type=int, default=2,
                        help="DOI partitions to resolve concurrently (default 2, or 1 for serial output)")
    parser.add_argument("--seed", type=int, default=DEFAULT_ORCID_SEED,
                        help="ORCID tie-breaking seed (default %(default)s)")
    parser.add_argument("--threads", type=int, default=4,
                        help="DuckDB threads for staging, divided among active workers with at least one each")
    parser.add_argument("--memory-limit", default="4GB",
                        help="DuckDB buffer limit for staging, divided among active workers")
    parser.add_argument("--scratch-dir", type=Path)
    args = parser.parse_args()
    merge_authors(**vars(args))


if __name__ == "__main__":
    main()
