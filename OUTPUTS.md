# Study output data dictionary

Start with [authors.parquet](#authorsparquet) for the names assigned to each paper. To measure how many papers still lack a byline, start with the study DOI list and keep papers with no matching author rows. A **byline** is the ordered list of authors credited on a paper.

The default location for these files is `outputs/`. The row counts come from the local Parquet file metadata inspected on December 28, 2026. They describe that run and can change with the inputs. The Work ID map is documented from its writer because a local copy was unavailable.

| File | What one row represents | Recorded rows |
| --- | --- | ---: |
| [doi_list.parquet](#doi_listparquet) | One citation input row, retaining its original DOI | 191,524,574 |
| [dois_needing_author_data.parquet](#dois_needing_author_dataparquet) | One distinct DOI selected for author enrichment | 75,441,021 |
| [openalex_authors.parquet](#openalex_authorsparquet) | One position on a matched OpenAlex byline | 152,310,179 |
| [orcids.parquet](#orcidsparquet) | One distinct name and source observation for an ORCID | 24,947,356 |
| [authors.parquet](#authorsparquet) | One retained author position on the selected byline for a study DOI | 560,533,404 before ORCID deduplication |
| [authors_excluded_dois.parquet](#authors_excluded_doisparquet) | One DOI excluded by the author merge's repeated-name rule | — |
| [author_gender.parquet](#author_genderparquet) | One eligible author position with a name-based gender estimate or abstention | 470,803,540 |
| [author_ethnicity.parquet](#author_ethnicityparquet) | One eligible author position with a name-based ethnicity estimate or abstention | 470,803,540 |
| [diversity.parquet](#diversityparquet) | One DOI with its gender and ethnicity diversity indices | — |
| [study_data.parquet](#study_dataparquet) | One citation input row with author count, team diversity, and OpenAlex field labels | — |
| [doi_openalex_fields.parquet](#doi_openalex_fieldsparquet) | One input DOI row with its primary field, when resolved | 191,524,574 |
| [doi_openalex_ids.parquet](#doi_openalex_idsparquet) | One input DOI row with its OpenAlex Work ID match or candidates | — |

See the [README](README.md#workflow) for the commands that produce these files. The three OpenAlex retrieval scripts use the **October 14, 2026** public Works snapshot. Each script checks the manifest date before reading the snapshot.

## Reading and joining the files

- **DOI** identifies a publication. The [normalization rule](src/lib/doi.py) trims spaces, lowercases the value, removes a leading `doi:` or DOI resolver URL, and trims again. It accepts HTTP and HTTPS URLs at `doi.org` and `dx.doi.org`. Blank results become null. For example, `https://doi.org/10.1234/ABC` and `doi: 10.1234/abc` both become `10.1234/abc`.
- **Original DOI values** appear in the DOI list and both maps. These files preserve repeated input rows. Before joining a map to author data, normalize its DOIs and reduce repeated mappings to one row per normalized DOI. Otherwise a paper can acquire duplicate author rows.
- **Author positions** start at 1. Sort by `doi` and `author_position` to reconstruct a byline. Files are written in batches, so physical row order carries no meaning. A paper's authors may appear in different orders in the citation and OpenAlex sources.
- **ORCID** identifies a researcher. Keep it as text to preserve leading zeros and the possible final `X`. One ORCID can have several name observations. Joining the entire lookup to author positions by ORCID can multiply rows.
- **Null** means that a value is missing, inapplicable, or unresolved. The field descriptions distinguish these cases where possible. A boolean stores `true` or `false`, with null allowed where specified. A list of text stores several strings in a single cell.

## doi_list.parquet

[export_column.py](utils/export_column.py) copies the `doi` column from `inputs/citations.parquet`. This is the input to both OpenAlex maps. The export preserves duplicates, blank strings, and nulls. Count distinct nonblank normalized DOIs for the number of papers used in DOI-level coverage calculations.

| Field | Type | Meaning |
| --- | --- | --- |
| `doi` | Text | DOI exactly as stored on the citation row, including any prefix, capitalization, or surrounding spaces. |

## dois_needing_author_data.parquet

[list_dois_needing_author_data.py](src/list_dois_needing_author_data.py) reads the JSON author lists in `inputs/citations.parquet`. It selects a DOI if **any** citation row for it meets at least one condition below.

- The author field is missing, blank, JSON null, or an empty array.
- The author field cannot be read as a JSON array.
- At least one position has a missing or initials-only given name. The script uses the first nonblank string in `given`, then `first`.

| Field | Type | Meaning |
| --- | --- | --- |
| `doi` | Text | Normalized, nonblank DOI to look up in OpenAlex. Each appears once, regardless of how many positions or citation rows triggered selection. |

The [initials rule](src/lib/names.py) recognizes single letters in alphabets with upper and lower case, sequences separated by spaces, periods or hyphens, and two adjacent uppercase letters. Examples include `J`, `J. P.`, `H.-J.`, and `DW`. It also flags some complete names written in capitals, such as `LI`. A full given name followed by a middle initial, such as `Julia M.`, passes the check.

A missing surname alone does **not** trigger retrieval. The [coverage report](src/report_author_name_coverage.py) includes missing surnames in its broader incomplete-name measure. It prints counts and percentages to the terminal. The selection file stores only the DOI, so the reason for inclusion must be checked in the citation data.

## openalex_authors.parquet

[fetch_openalex_authors.py](src/fetch_openalex_authors.py) looks up the selected DOIs in OpenAlex Works. It retains **every position** on a byline when exactly one Works row matches the normalized DOI. A DOI contributes zero rows when there is no match, more than one matching Works row, or an empty or missing authorship list. The run summary reports counts for those outcomes.

The pair `(doi, author_position)` identifies a row within this file. In the table below, `a` is one entry in the Work's `authorships` array. The six fields copied from that entry can be missing.

| Field | Type | Meaning |
| --- | --- | --- |
| `doi` | Text | Normalized DOI of the matched Work. Repeats for each author position. |
| `author_position` | 64-bit integer | Index of the entry in the OpenAlex array, starting at 1. This records order, with no inference about contribution or corresponding authorship. |
| `raw_author_name` | Text | Publication name from `a.raw_author_name`. May include initials, punctuation, a surname first, or a collective author. |
| `author_display_name` | Text | Display name from `a.author.display_name` for the OpenAlex author linked to this position. It may expand initials or disagree with the publication name. |
| `openalex_author_id` | Text | OpenAlex author identifier from `a.author.id`, typically a URL such as `https://openalex.org/A5026866208`. Identifies the author profile. |
| `raw_orcid` | Text | ORCID reported for this authorship in `a.raw_orcid`, preserved in the source format. |
| `author_orcid` | Text | ORCID associated with the linked profile in `a.author.orcid`. It can differ from `raw_orcid`. |
| `observed_orcids` | List of text | All values supplied in `a.author.observed_orcids`. An empty list contains no entries. A null list means the list itself was absent. Retained for review. The lookup and merge use the two individual ORCID fields. |

For example, OpenAlex gives `A. G. Yodh` as the raw name and `Arjun G. Yodh` as the display name for position 3 of `10.1021/acs.jpcb.9b03419`. Both versions are available here for checking the merge.

## orcids.parquet

[extract_orcids.py](src/extract_orcids.py) builds a lookup from citation author entries and the two name–ORCID pairs in the OpenAlex export. All names come from those files. The script makes no direct requests to the ORCID registry.

An ORCID can appear on several rows, including rows with no usable name. The script groups observations by ORCID, name fields, source, and the two OpenAlex checks. It normalizes Unicode and whitespace and ignores case when collapsing duplicates. The file omits publication DOIs and occurrence counts, so the number of rows for an ORCID measures distinct observations rather than publication frequency.

| Field | Type | Meaning |
| --- | --- | --- |
| `orcid` | Text | Identifier in the form `0000-0002-1825-0097`. The script accepts URLs, hyphenated IDs, or compact IDs, then checks the format and final check digit. Malformed IDs and IDs that fail the checksum are excluded. |
| `given` | Text | Given and middle names or initials from the citation's `given` or `first` field, or from a successful OpenAlex name split. Null when missing, skipped, or unresolved. |
| `surname` | Text | Family name from the citation's first usable `family`, `surname`, or `last` field, in that order, or from a successful split. Null when unavailable. Corresponds to `family` in the merged file. |
| `name_conflict` | Boolean | Same flag on every row for an ORCID. True if there are two or more distinct nonblank given names **or** two or more distinct nonblank surnames after case, whitespace, and Unicode normalization. Initials and expansions such as `J.` and `Jane` count as different. Missing values alone cause no conflict. |
| `full_name` | Text | OpenAlex name before splitting, with whitespace and Unicode normalized. Preserved even when splitting fails or is skipped. Null for citation observations and missing OpenAlex names. |
| `name_source` | Text | `citations` for a structured citation entry, `openalex_raw` for the publication name paired with `raw_orcid`, or `openalex_profile` for the display name paired with `author_orcid`. |
| `orcid_disagreement` | Boolean | True when the same OpenAlex position has two different, correctly formatted ORCID strings after normalization. This comparison precedes checksum validation. False for citation rows and when one ID is absent or malformed. |
| `byline_compatible` | Boolean | On profile rows, true when the display name passes the publication-name comparison below. False includes insufficient evidence. Null for citation and raw byline rows. |
| `name_split_rule` | Text | Rule used to divide an OpenAlex name or the reason the attempt failed. Null for citation rows and OpenAlex observations skipped by the identity checks. See [name splitting](#name-splitting). |

For the profile check, the script lowercases names and splits them on spaces, periods, commas, and hyphens. Both names must have the same number of parts, at least two, with identical last parts. Each earlier part must match or be a raw initial that starts the corresponding profile part. For example, `J. Smith` matches `Jane Smith`, while `J. Smith` and `Jane A. Smith` have different numbers of parts.

The lookup skips splitting both OpenAlex observations when their IDs disagree. It also skips profile names that fail the byline check. Only structured `given` and `surname` values enter the conflict calculation. Two different unsplit strings alone cannot set `name_conflict`.

### Name splitting

Both the lookup and the final merge use [split_author_name](src/lib/names.py). The lookup tries citation surnames associated with the same ORCID when available. The merge can also use a surname from the current citation or another name on the same authorship. The function preserves initials and middle names with the given name and removes recognized suffixes such as `Jr.` before splitting.

Successful labels describe the evidence and the order in the source string. The suffix `given_first` means given name followed by family name. The suffix `family_first` means the reverse.

| Rule | How to read it |
| --- | --- |
| `known_family_given_first`, `known_family_family_first` | A supplied surname matches a complete end of the name or one side of a comma. This can establish a multiword surname. |
| `initials_given_first`, `initials_family_first` | Initials identify the given-name side, as in `J. M. Bennett` or `Bennett, J. M.`. |
| `middle_initial_given_first`, `middle_initial_family_first` | A full given name followed by middle initials indicates the order, as in `Julia M. Bennett` or `Bennett, Julia M.`. |
| `first_initial_family_first` | A comma precedes an initial and a full middle name, as in `Smith, J. Robert`. |
| `comma_family_first` | With no stronger evidence, a plausible comma-separated pair such as `Bennett, Julia` is read as family name first. |
| `two_word_given_first` | With no stronger evidence, two eligible words such as `Julia Bennett` are read as given name first. |

Unsuccessful attempts leave both parsed components null. `missing` means the input name was blank or absent. `no_boundary` means there were no two usable sides, as with a surname alone. `unsupported` indicates a form the parser rejects, such as multiple commas or embedded digits. `family_mismatch` means no supplied surname fit. `ambiguous` means the available evidence failed to establish a single split.

## authors.parquet

[merge_authors.py](src/merge_authors.py) combines `inputs/citations.parquet`, `openalex_authors.parquet`, and `orcids.parquet`. Each row has a unique **normalized DOI and one-based author position**. An author who appears on ten papers can contribute ten rows.

### Which positions are present?

1. The merge considers nonblank normalized citation DOIs. For duplicate DOIs it takes the longest citation byline, breaking length ties by sorting the original JSON text in ascending order.
2. A populated citation array determines the number and order of positions. Even an entry with no usable name keeps its place. Extra OpenAlex authors do not extend that byline.
3. An empty, missing, or unreadable citation byline uses the available OpenAlex byline. **A DOI with no positions in either source has no rows in this file.** A missing paper and a paper with one unnamed author therefore contribute different row counts.
4. After screening the names, the merge excludes a whole DOI if three consecutive original positions have identical given and family values, at least one name component is populated, and all three lack an accepted ORCID. It applies this rule to the selected citation or OpenAlex byline before removing individual duplicate positions.
5. For positions sharing an ORCID on the same DOI, the merge checks that every pair has compatible names with at least one comparable component before using ORCID lookup. If any pair disagrees or lacks enough evidence, the merge keeps all positions, retains the observed ID for review, and skips name enrichment through it on those positions. Otherwise the merge keeps one position, preferring complete screened names and then names with more populated components. A seeded hash breaks ties. Surviving positions keep their original numbers, so a byline may have gaps.

| Field | Type | Meaning |
| --- | --- | --- |
| `doi` | Text | Normalized citation DOI shared by all positions on the paper. |
| `author_position` | 64-bit integer | Position on the selected byline, starting at 1. An OpenAlex match may come from another position if the authors were reordered. |
| `given` | Text | Selected given name, including available middle names or initials. Initials are retained when no supported expansion is available. Null if missing or removed by the name quality screen. |
| `family` | Text | Selected family name, including any retained particles or multiple words. Null if unresolved or removed by the name quality screen. |
| `orcid` | Text | Selected, checksum-validated ORCID in hyphenated form. A valid citation ID takes precedence, followed by a usable raw OpenAlex ID and then a profile ID. Null if none is accepted. |
| `name_complete` | Boolean | True when both name components survive the name quality screen and `given` goes beyond [initials](#dois_needing_author_dataparquet). The test can pass without an ORCID or with a conflict. |
| `given_source` | Text | [Source and parsing rule](#how-to-read-the-name-sources) for the selected `given` value. Null if `given` is missing. |
| `family_source` | Text | [Source and parsing rule](#how-to-read-the-name-sources) for the selected `family` value. It may differ from `given_source`. Null if `family` is missing. |
| `orcid_source` | Text | `citations`, `openalex_raw`, or `openalex_profile` identifies the field that supplied the ID. Null when the ID is missing. |
| `match_rule` | Text | How this position was associated with an OpenAlex entry, or why it stands alone. The six values are listed below. |
| `conflict` | Boolean | True when resolution encountered competing name or identifier evidence or an ambiguous position match. It stays true when source priority resolved the disagreement. False means the merge detected no such conflict, including cases with little evidence. |
| `classification_blocked` | Boolean | True when `conflict` is true and the name is incomplete or at least one name component came from outside the citation byline. A complete name with both `given_source` and `family_source` equal to `citations` can be classified even when `conflict` is true. Classifiers also require `name_complete = true`. |
| `name_quality_issue` | Text | `invalid_given`, `invalid_family`, or `invalid_given_and_family` when a malformed component was cleared. `non_person_byline` when both name fields were cleared because the selected byline matched an editorial or organization rule. Null when the screen removed no name data. |
| `shared_orcid_conflict` | Boolean | True when a repeated ORCID on the DOI has conflicting names or too little independent name evidence to establish a match. All positions in the group are retained and also have `conflict = true`. The retained ORCID is disputed and supplied no lookup-based name information for those positions. |

### How to read `match_rule`

| Value | Meaning |
| --- | --- |
| `orcid` | A shared ID uniquely paired a citation position with an OpenAlex position. The positions can differ. |
| `unique_name` | After reserving ID matches, a compatible family name and available given-name evidence identified one match in both directions. A unique surname can suffice when given names are missing. |
| `position` | The lists had equal lengths, prior matches preserved order, and the position was undisputed. The merge considered the OpenAlex entry at the same index. Later checks can still reject its data. |
| `ambiguous` | Competing assignments prevented a unique match. The merge kept the citation position and flagged the conflict. |
| `citation_only` | No OpenAlex entry was paired with this citation position. Its citation ORCID may still supply a name through the lookup. |
| `openalex_byline` | The paper had no usable citation byline, so OpenAlex supplied the position itself. |

### How to read the name sources

**`given_source = openalex_profile.two_word_given_first` means the merge used the first word of the OpenAlex display name as the given name.** Read the label in two parts.

- `openalex_profile` identifies the input field, `author_display_name` in `openalex_authors.parquet`.
- `two_word_given_first` describes how the parser divided that field. It found two full words without a comma and assumed the first was the given name and the second was the family name. For `Alex Kluge`, the parser proposed `given = Alex` and `family = Kluge`. This rule infers name order from the format. A family-first display name in the same format could be reversed.

Each source label applies only to its own column. If `family_source` also says `openalex_profile.two_word_given_first`, the merge used the second word of the display name for `family`. If it says `citations`, the merge kept the surname from the citation, even when both sources spelled it identically.

| `given_source` or `family_source` | Where the value came from |
| --- | --- |
| `citations` | Structured name on this citation position. |
| `openalex_raw.<rule>` | The parser split `raw_author_name` on the matched OpenAlex entry. For example, `openalex_raw.comma_family_first` reads `Bennett, Julia` as family name `Bennett` and given name `Julia`. |
| `openalex_profile.<rule>` | The parser split `author_display_name` on the matched OpenAlex entry. The part after the dot identifies the [split rule](#name-splitting). |
| `orcid.citations` | A citation name associated with the selected ORCID in the lookup, potentially from another paper. |
| `orcid.openalex_raw` | A structured name from an OpenAlex publication observation in the lookup. |
| `orcid.openalex_profile` | A structured name from an eligible OpenAlex profile observation in the lookup. |

For labels beginning with `orcid.`, the part after the dot identifies the original source of the lookup observation. To review how an OpenAlex observation was split, check `name_split_rule` in `orcids.parquet` for the same ORCID, source, and name. Several observations may match.

### How the merge chooses among names

The merge starts with citation names and considers the publication byline before the profile. It fills gaps and expands compatible initials. Name comparisons ignore case, accents, and punctuation, allow omitted middle names, and check shared initials in order. For example, `J. P. Smith` can match `John Paul Smith` but conflicts with `Jane Marie Smith`.

The merge then checks eligible ORCID observations against the evidence for this position. It prefers full given names over initials and publication observations over profile observations among otherwise comparable candidates. If equally preferred expansions disagree, the merge keeps the existing partial value. Repeated observations carry no extra votes.

The merge screens the selected names from every source before assigning `name_complete`. It clears any component with no Unicode letters, a replacement character (`�`), obvious contact or markup text, or a literal placeholder such as `null`, `Unknown`, or `N/A`. It clears both components when the selected name matches an explicit non-person byline such as `The Publisher` or contains a group or institution indicator such as `consortium`, `study group`, or `association`. The rules accept letters from any writing system. The position, ORCID evidence, and conflict flag remain available for auditing. A cleared component has a null source.

`orcids.name_conflict` compares structured spellings across an ID. `authors.conflict` records disagreement during resolution of a specific position. `authors.name_complete` measures how much of the name is present. For example, `J.` and `Jane` can trigger the lookup flag while yielding a compatible, complete name on the paper.

### Worked examples from one paper

For DOI `10.1007/jhep05(2016)179`, the inspected export shows two ways the merge expanded a given name using an OpenAlex profile.

| Position in `authors.parquet` | Selected name | `given_source` | `family_source` | How the parser determined name order |
| --- | --- | --- | --- | --- |
| 418 | Adam Ryszard Kisiel | `openalex_profile.known_family_given_first` | `citations` | The known surname `Kisiel` established the boundary. The parser kept both preceding words in `given`. |
| 424 | Alex Kluge | `openalex_profile.two_word_given_first` | `citations` | The parser assumed given name first for the two-word display name `Alex Kluge`. The merge used `Alex` and retained the citation surname. |

The second author appears at **position 423 in OpenAlex** as `A. Kluge` on the publication and `Alex Kluge` on the profile. The merge paired that entry with citation position 424 by a unique compatible name (`match_rule = unique_name`). Both `name_complete` and `conflict` are true. The row contains a full name and flags competing evidence, but the flag alone does not identify which observations disagreed.

## doi_openalex_fields.parquet

[map_openalex_fields.py](src/map_openalex_fields.py) maps every row of `doi_list.parquet` to the field of the Work's primary topic. Multiple Works can share a DOI. The mapper keeps a code when all available nonnull codes agree, even if some matches lack a field.

| Field | Type | Meaning |
| --- | --- | --- |
| `doi` | Text | Original DOI from the input row. Matching uses the normalized value. |
| `field_id` | 32-bit integer | Numeric code from `primary_topic.field.id`. For example, `https://openalex.org/fields/32` becomes `32`, Psychology. Null when no Work matched, all matching Works lacked a field, or matching codes disagreed. |

Join `field_id` to the [field dictionary](inputs/openalex_fields.csv) for `field_name` and the broader `domain_name`. Unknown nonnull codes stop the export. The run summary counts the three reasons for a null field separately. The Parquet file stores no per-row reason.

## doi_openalex_ids.parquet

[map_openalex_dois.py](src/map_openalex_dois.py) maps each row of `doi_list.parquet` to OpenAlex Works. It collects distinct nonnull Work IDs for the normalized DOI across all snapshot batches. The author and field workflows query by DOI independently of this map.

| Field | Type | Meaning |
| --- | --- | --- |
| `doi` | Text | Original DOI from the input row, including repeats and missing values. |
| `openalex_id` | Text | Work identifier as supplied in OpenAlex `id` when exactly one distinct ID matched. Null for zero or multiple matches. |
| `candidate_openalex_ids` | List of text | Sorted, distinct Work IDs when two or more matched. Null for zero or one match. The order carries no preference. |

When both ID fields are null, there was no usable ID. Repeated Works rows with the same ID yield one unique ID here. The author extraction step skips a DOI with multiple Works rows even when those rows repeat the same ID.

## author_gender.parquet

[classify_author_gender.py](src/classify_author_gender.py) reads `authors.parquet` and keeps positions where `name_complete = true` and `classification_blocked = false`. Older author files without the new flag use `conflict = false`. It passes `given`, which may include middle names or initials, to [nomquamgender](https://github.com/ianvanbuskirk/nomquamgender#annotate-names). The library transliterates and lowercases the input, looks up the full given-name string, and tries its first word if the full string is absent. The estimates describe associations in the library's reference data and do not establish anyone's gender identity.

| Field | Type | Meaning |
| --- | --- | --- |
| `doi` | Text | Normalized DOI copied from `authors.parquet`. |
| `author_position` | 64-bit integer | One-based author position copied from `authors.parquet`. Join on both `doi` and `author_position`. |
| `gender_estimate` | Text | Name-based label. `gf` means gendered female and `gm` means gendered male. With the default cutoff, scores at or above 0.90 receive `gf` and scores at or below 0.10 receive `gm`. The label is null when the score falls between the cutoffs or no score is available. |
| `p_gendered_female` | 64-bit float | The library's name-association score from 0 to 1. Higher values indicate a stronger association with the gendered-female category. The score is retained when the script abstains because it is too close to 0.50. Null when the library has no reference score. |
| `name_used` | Text | Normalized spelling matched in the reference data. For example, a given value of `Julia M.` can match `julia`. Null when no score is available. |
| `reference_sources` | 64-bit integer | Number of reference datasets that supplied information about `name_used`. Zero when there is no reference match. |
| `reference_count` | 64-bit integer | Total empirical observations of `name_used` reported by those sources. Some datasets supply estimates without reporting observation counts, so a score can exist even when the count is zero. This count comes from the reference data rather than the study's author rows. |

An eligible author with a null label still has an output row. A score of 0.50 indicates weak evidence for either label, while a null score indicates that the library supplied no estimate. When there is no reference match, both reference counts are zero. The counts describe the evidence available for the name rather than confidence about an individual author.

Gender classification uses one worker by default. With `--workers 2` or a larger count, workers score separate ranges of input row groups with their own name caches. The script combines a bounded number of temporary parts in input order into one output file.

## author_ethnicity.parquet

[classify_author_ethnicity.py](src/classify_author_ethnicity.py) passes the `given` and `family` fields to Ethnicolr's [Wikipedia/Wikidata full-name model](https://appeler.github.io/ethnicolr/model_cards.html). One row is exported for each position with `name_complete = true` and `classification_blocked = false`, including positions the model declines to score. Older author files without the new flag use `conflict = false`. The model's categories and probabilities describe name patterns in its reference data. The script applies no additional probability cutoff.

Within a run, the classifier can reuse a prediction or abstention for an exact pair of `given` and `family` values. It keeps up to 500,000 recently used pairs in memory by default. Use `--cache-size` to change this limit or set it to zero to disable reuse across batches.

| Field | Type | Meaning |
| --- | --- | --- |
| `doi` | Text | Normalized DOI copied from `authors.parquet`. |
| `author_position` | 64-bit integer | One-based position copied from `authors.parquet`. Join on both keys. |
| `ethnicity_estimate` | Text | Name category with the highest model probability, stored as the full Ethnicolr label, such as `Asian,GreaterEastAsian,Japanese`. The commas are part of a single label. Null when the model abstains. |
| `predicted_probability` | 32-bit float | The probability, from 0 to 1, assigned to the category in `ethnicity_estimate`. Null when the model abstains. For example, 0.60 means the top category received 60% of the model's probability mass for that name. The local export records `legacy-unaudited` calibration status, so the value should be read as a model score rather than a validated probability of an individual author's ethnicity. |
| `scored` | Boolean | True when Ethnicolr produced a usable distribution over the 13 categories. With the settings used for this export, every scored row also receives a label. |
| `script_supported` | Boolean | True when the normalized name has letters and all of its letters are Latin. A supported name can still be unscored if its character features are absent from the model vocabulary. |
| `abstained` | Boolean | True when Ethnicolr returned no label for an eligible position. The DOI and position stay in the file, with null label and probability. Positions excluded by the eligibility filter have no row. |
| `abstention_reason` | Text | Reason Ethnicolr returned no label. Null for labeled rows. The table below lists the codes observed in the local export. |

| Observed `abstention_reason` | Meaning | Recorded rows |
| --- | --- | ---: |
| `unsupported-script` | At least one letter in the normalized name is outside the Latin script. | 3,365,421 |
| `no-letters` | The normalized name contains no letters. | 16,570 |
| `out-of-vocabulary` | The name passes the script check, but the model recognizes none of its character features. | 15 |

The inspected file has the eight columns above and 467,421,534 labeled rows. The script can also write the optional columns below with `--all-probabilities`. Each stores a 32-bit floating-point probability from 0 to 1, or null if the name was unscored. The label strings are Ethnicolr's original categories.

| Optional field | Ethnicolr category |
| --- | --- |
| `p_eastasian` | `Asian,GreaterEastAsian,EastAsian` |
| `p_japanese` | `Asian,GreaterEastAsian,Japanese` |
| `p_indiansubcontinent` | `Asian,IndianSubContinent` |
| `p_africans` | `GreaterAfrican,Africans` |
| `p_muslim` | `GreaterAfrican,Muslim` |
| `p_british` | `GreaterEuropean,British` |
| `p_easteuropean` | `GreaterEuropean,EastEuropean` |
| `p_jewish` | `GreaterEuropean,Jewish` |
| `p_french` | `GreaterEuropean,WestEuropean,French` |
| `p_germanic` | `GreaterEuropean,WestEuropean,Germanic` |
| `p_hispanic` | `GreaterEuropean,WestEuropean,Hispanic` |
| `p_italian` | `GreaterEuropean,WestEuropean,Italian` |
| `p_nordic` | `GreaterEuropean,WestEuropean,Nordic` |

## diversity.parquet

[compute_diversity.py](src/compute_diversity.py) combines `author_gender.parquet` and `author_ethnicity.parquet` by DOI and author position before aggregating to one row per DOI. It includes papers with at least one valid classification on either dimension. Gender classifications are `gf` and `gm`. Ethnicity classifications are the original Ethnicolr labels on scored rows with no abstention. The script applies no additional probability cutoff.

| Field | Type | Meaning |
| --- | --- | --- |
| `doi` | Text | Unique normalized DOI carried over from the classification files. |
| `gender_blau` | 64-bit float | Team-size-adjusted Blau index among the paper's gender-classified authors. Null if fewer than two have a gender label. |
| `ethnicity_blau` | 64-bit float | Team-size-adjusted Blau index among the paper's ethnicity-classified authors. Null if fewer than two have an ethnicity label. |

For each dimension, let `n` be the number of classified positions and `n_k` the number in category `k`. The adjusted index is `1 - sum(n_k * (n_k - 1)) / (n * (n - 1))`. It gives the fraction of distinct pairs of classified authors with different labels. For example, if three authors have gender labels `gf`, `gf`, and `gm`, two of the three distinct pairs differ, so the index is 2/3. If two authors are classified and both share a label, the index is 0. The finite-team correction uses only the number classified for the relevant dimension. [Harrison and Klein (2007)](https://faculty.wharton.upenn.edu/wp-content/uploads/2012/05/Harrison-Klein_2007_AMR.pdf#page=13)

A paper can appear with both indices null if its classifications fall short of two authors on each dimension. To include papers with no valid author classifications, start from the study DOI list, normalize and deduplicate its DOIs, and left join this file by DOI.

Use `--workers 2` or a larger count to compute separate DOI partitions in parallel after staging each pass. The main process combines their temporary files into one export. The default is one worker. The DuckDB memory budget and threads are divided among active workers, with at least one thread each.

## authors_excluded_dois.parquet

[merge_authors.py](src/merge_authors.py) writes this companion file next to the author export, even when the list is empty. For a custom author filename such as `authors_screened.parquet`, the companion is `authors_screened_excluded_dois.parquet`. Keep the files together so the study merge can apply the same exclusions. Both Parquet footers carry the same `author_exclusion_run` identifier, and the author footer records the list size in `author_exclusion_rows`.

| Field | Type | Meaning |
| --- | --- | --- |
| `doi` | Text | One normalized DOI excluded from [authors.parquet](#authorsparquet) by the rule for consecutive repeated names. |

## study_data.parquet

[merge_study_data.py](src/merge_study_data.py) removes citation rows whose normalized DOI appears in the author export's [companion list](#authors_excluded_doisparquet). It then left joins [diversity.parquet](#diversityparquet), [doi_openalex_fields.parquet](#doi_openalex_fieldsparquet), and fallback author counts from [authors.parquet](#authorsparquet) to the remaining citation rows by normalized DOI. It preserves the original DOI and any repeated citation rows for included papers. Identical field assignments for the same normalized DOI collapse to one lookup row. Multiple diversity rows or conflicting field codes for one DOI cause the merge to stop.

Use `--drop-no-authors` to keep only citation rows with a positive `author_count` after checking the citation byline and the fallback in `authors.parquet`. The filter removes rows with a count of zero or null and reports how many were dropped. A retained row with `author_count_source = 'authors'` still shows the original citation byline in `authors`, which can be empty. Look up the recovered names in `authors.parquet` by normalized DOI. The filter counts positions, including positions whose names are missing.

Use `--workers 2` or a larger count to join separate DOI partitions in parallel after staging each pass. The main process combines a bounded number of temporary parts into one export. The default is one worker. The DuckDB memory budget and threads are divided among active workers, with at least one thread each.

| Field | Type | Meaning |
| --- | --- | --- |
| `doi` | Text | Original DOI from the citation row, including any variation in spelling or capitalization. |
| `authors` | Text | Original JSON-encoded citation byline. |
| `year` | 64-bit integer | Publication year from the citation file. |
| `supporting` | 64-bit integer | Supporting citation count from the citation file. |
| `contradicting` | 64-bit integer | Contradicting citation count from the citation file. |
| `mentioning` | 64-bit integer | Mentioning citation count from the citation file. |
| `total` | 64-bit integer | Total citation count from the citation file. |
| `gender_blau` | 64-bit float | Adjusted gender Blau index. Null if the index is unavailable for the DOI. |
| `ethnicity_blau` | 64-bit float | Adjusted ethnicity Blau index. Null if the index is unavailable for the DOI. |
| `field_name` | Text | Name for the OpenAlex primary field code, looked up in `inputs/openalex_fields.csv`. Null if no code is available. |
| `domain_name` | Text | Broader domain for that field, from the same dictionary. Null if no code is available. |
| `author_count` | 64-bit integer | Number of positions in a nonempty citation byline, including entries with missing names. For an empty, missing, or unreadable byline, counts the positions for that DOI in `authors.parquet` when available. Without a match, an empty array counts as zero and a missing or unreadable byline yields null. |
| `author_count_source` | Text | `citations` for a count from the original citation byline, including an empty array left at zero. `authors` for a count from `authors.parquet`. Null when no count is available. |

The field and domain names replace `field_id`. The four citation counts are set to zero when all four are null across every row for the normalized DOI. If the DOI is missing, the check uses that row alone. When any citation count is recorded for a DOI, its counts are copied as supplied, including any nulls. The author count includes all positions from the selected source and can differ from the numbers of classified authors used for the two diversity indices.

## File metadata and reproducibility

Parquet stores file-level information in its footer. These values describe the whole export and are separate from the columns above. Paths reflect the machine and command used to create each file.

| File | Metadata recorded by the study scripts |
| --- | --- |
| DOI list and author retrieval list | No additional study-specific metadata. |
| All three direct OpenAlex exports | `openalex_snapshot_date` gives the release date. `openalex_manifest` gives the URL of the file listing the Works snapshot parts. |
| OpenAlex authors | `retrieved_at_utc` records when extraction began, `doi_input` identifies the requested DOI file, and `work_files_scanned_per_pass` counts snapshot files per pass. |
| ORCID lookup | `citations_input` and `openalex_input` give input paths. `citation_rows` and `openalex_author_rows` give input sizes. `row_grain`, `name_conflict_rule`, and `name_split_rule` describe the unit of observation and name processing. `openalex_snapshot_date` is copied when available. |
| Merged authors | `citations_input`, `openalex_input`, and `orcids_input` give paths. `citations_rows`, `openalex_rows`, and `orcids_rows` give input sizes. Available release dates are copied as `openalex_snapshot_date` and `orcids_snapshot_date`. `row_grain`, `positions`, `completeness`, `initials_pattern`, `derivation`, `conflict`, `classification_blocked`, and `name_quality_issue` describe position selection, name screening, and which conflicts prevent classification. `orcid_deduplication_rule`, `orcid_deduplication_seed`, and `orcid_deduplication_duckdb_version` record how repeated ORCIDs were resolved. |
| Field map | `doi_input` and `field_dictionary` identify inputs. `openalex_field_path` gives the source field. `row_grain` and `field_resolution` describe row retention and how competing codes are handled. |
| Work ID map | `duckdb_version` records the DuckDB version used to build the map. |
| Author gender | `authors_input`, `authors_rows`, `eligibility`, and `model_input` describe the source, selection, and name field. `model` and `nomquamgender_version` identify the estimator and installed package version. `max_uncertainty` gives the cutoff on the smaller of the two category probabilities, and `classification_rule` records how the score maps to a label. |
| Author ethnicity | `authors_input`, `authors_rows`, `eligibility`, and `model_input` describe the input and selection. `model` and `ethnicolr_version` record the estimator and package version. When inference runs, the footer also records available `model_id`, `model_revision`, `reference_population`, and `calibration_status` values from Ethnicolr. `category_labels` lists the model labels and `probability_columns` maps any optional probability columns to them. `name_cache_size` records the maximum number of name pairs retained across batches. |
| Diversity | `gender_input`, `ethnicity_input`, `gender_input_rows`, and `ethnicity_input_rows` identify the input files and their row counts. `row_grain`, `gender_eligibility`, `ethnicity_eligibility`, `adjustment`, and `minimum_classified_authors` record the row selection and index definition. |
| Study data | `citations_input`, `authors_input`, `diversity_input`, `fields_input`, and their corresponding `*_rows` values record the input files and row counts. `author_exclusions_input` and `author_exclusions_rows` record the path and size of the companion list when used. `field_dictionary` identifies the lookup CSV. `row_grain`, `doi_match`, `citation_count_rule`, and `author_count_rule` record the merge policies. `author_filter` records whether the export requires a positive author count. `openalex_snapshot_date` is copied from the field map when available. |
