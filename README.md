# Author diversity study

This repository prepares data for a study of the association between author-team ethnic diversity and scientific citation outcomes. The study uses citations received, including supporting and contrasting citations from scite.ai, as a proxy for research quality. The scripts measure author-name coverage, retrieve additional author and field metadata from OpenAlex, and assemble name observations linked to ORCID iDs.

The study design calls for name-based demographic estimates and separate exploratory, confirmatory, and holdout datasets for analysis in R. See [AGENTS.md](AGENTS.md) for the research and data-handling conventions.

## Setup

Use Python 3.12 or later in the Python 3 series and Poetry. Run the commands from the repository root.

```bash
poetry install --no-root
```

The scripts use DuckDB and PyArrow. The OpenAlex extraction steps need network access to the public Works snapshot on Amazon S3 and DuckDB's `httpfs` extension.

## Data inputs

| File | Contents |
| --- | --- |
| `inputs/citations.parquet` | Local citation data with a string `doi` column and an `authors` column containing JSON-encoded bylines. The study file also contains publication year and citation counts. Supply this file separately. |
| `outputs/doi_list.parquet` | One string column named `doi`, used as the input list for the OpenAlex field and work-ID maps. |
| [inputs/openalex_fields.csv](inputs/openalex_fields.csv) | OpenAlex field codes with their field and domain names. |

Reuse an existing DOI list when it covers the study sample. To create it from the citation file, run the column export once.

```bash
mkdir -p outputs
poetry run python utils/export_column.py inputs/citations.parquet doi outputs/doi_list.parquet
```

## Workflow

### Author coverage and enrichment

```bash
poetry run python src/report_author_name_coverage.py
poetry run python src/list_dois_needing_author_data.py
poetry run python src/fetch_openalex_authors.py
poetry run python src/extract_orcids.py
```

1. [Report author-name coverage](src/report_author_name_coverage.py). Prints the percentages of distinct normalized DOIs with empty author fields and with missing or incomplete name data. The broader measure includes empty or unreadable bylines, missing or initials-only given names, and missing surnames.
2. [Select DOIs for enrichment](src/list_dois_needing_author_data.py). Writes `outputs/dois_needing_author_data.parquet` for empty or unreadable bylines and bylines with at least one missing or initials-only given name. The initials rule also flags two uppercase letters as possible initials.
3. [Fetch OpenAlex authorships](src/fetch_openalex_authors.py). Reads that DOI list and writes `outputs/openalex_authors.parquet` with one row per byline position for works with a unique OpenAlex match. It retains publication and profile names, the OpenAlex Author ID, and the corresponding ORCID fields.
4. [Build the ORCID name lookup](src/extract_orcids.py). Combines citation and OpenAlex observations in `outputs/orcids.parquet`. It retains name variants and their sources, flags conflicts, and keeps OpenAlex full names when there is no reliable given-name and surname split.

### OpenAlex field and work-ID maps

```bash
poetry run python src/map_openalex_fields.py
poetry run python src/map_openalex_dois.py
```

- [Map primary fields](src/map_openalex_fields.py). Writes `outputs/doi_openalex_fields.parquet` with an integer `field_id` from `primary_topic.field.id`, checked against the field dictionary. Missing or conflicting assignments are stored as null.
- [Map Work IDs](src/map_openalex_dois.py). Writes `outputs/doi_openalex_ids.parquet`. A unique match gets a Work ID. Ambiguous matches retain the candidate IDs.

The OpenAlex scripts are pinned to the **October 14, 2026** public Works snapshot. They normalize DOIs for matching, read snapshot files in batches, and release scratch files after each pass. Use `--scratch-dir` to place temporary data on another volume. A smaller `--partitions-per-pass` reduces scratch usage and increases the number of snapshot scans. Scripts that write Parquet accept `--output` for a new destination.

## Tests

```bash
poetry run python -m unittest discover -s tests -v
```

The tests use small Parquet fixtures to check DOI matching, author-name selection, and cleanup after failed reads.

## Citation

Use [CITATION.cff](CITATION.cff) to cite the repository.
