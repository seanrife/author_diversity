#!/usr/bin/env bash
# Fill in missing Parquet exports using the selected processing settings.
set -euo pipefail

usage() {
    printf '%s\n' 'Usage: bash run_pipeline.sh [--dry-run] [--ludicrous]' \
        '  --dry-run     Print the commands for missing outputs.' \
        '  --ludicrous   Use more CPU, RAM, and scratch space to speed up processing.'
}

dry_run=false
ludicrous=false
for option in "$@"; do
    case "$option" in
        --dry-run) dry_run=true ;;
        --ludicrous) ludicrous=true ;;
        -h|--help) usage; exit 0 ;;
        *) usage >&2; exit 2 ;;
    esac
done

cd -- "$(dirname -- "${BASH_SOURCE[0]}")"

citations=inputs/citations.parquet
field_dictionary=inputs/openalex_fields.csv
doi_list=outputs/doi_list.parquet
enrichment_dois=outputs/dois_needing_author_data.parquet
openalex_authors=outputs/openalex_authors.parquet
orcids=outputs/orcids.parquet
authors=outputs/authors.parquet
excluded_dois=outputs/authors_excluded_dois.parquet
gender=outputs/author_gender.parquet
ethnicity=outputs/author_ethnicity.parquet
diversity=outputs/diversity.parquet
fields=outputs/doi_openalex_fields.parquet
study_data=outputs/study_data.parquet

# The author merge produces this pair together. It cannot replace an existing
# member, and exclusions from a different run may describe different bylines.
if [[ -f "$authors" && ! -f "$excluded_dois" ]] ||
   [[ ! -f "$authors" && -f "$excluded_dois" ]]; then
    printf 'Incomplete author export. Restore the matching file for %s and %s before continuing.\n' \
        "$authors" "$excluded_dois" >&2
    exit 1
fi

if ! "$dry_run"; then
    mkdir -p outputs
fi

# Each call lists the output, the required inputs, and the producer after --.
# In a dry run, a missing prerequisite may be the output of an earlier step.
run_if_missing() {
    local output=$1
    shift
    if [[ -f "$output" ]]; then
        printf 'Skipping existing %s\n' "$output"
        return
    fi
    if [[ -e "$output" || -L "$output" ]]; then
        printf 'Output path is occupied: %s\n' "$output" >&2
        return 1
    fi
    while [[ $1 != -- ]]; do
        if ! "$dry_run" && [[ ! -r "$1" || ! -f "$1" ]]; then
            printf 'Cannot build %s. Missing or unreadable input: %s\n' "$output" "$1" >&2
            return 1
        fi
        shift
    done
    shift

    if "$ludicrous"; then
        # The DuckDB budget is shared across workers in partitioned producers.
        # Keep the study merge's pass size at its default to limit spill.
        local duckdb_args=(--threads 8 --memory-limit 8GB)
        case "$1" in
            utils/export_column.py) set -- "$@" --batch-rows 500000 ;;
            src/list_dois_needing_author_data.py) set -- "$@" --batch-rows 1500000 ;;
            src/fetch_openalex_authors.py|src/map_openalex_fields.py)
                set -- "$@" "${duckdb_args[@]}" --file-batch-size 32 --partitions-per-pass 32 ;;
            src/extract_orcids.py) set -- "$@" "${duckdb_args[@]}" --batch-rows 500000 ;;
            src/merge_authors.py|src/compute_diversity.py)
                set -- "$@" "${duckdb_args[@]}" --workers 4 --partitions-per-pass 64 ;;
            src/classify_author_gender.py) set -- "$@" --workers 6 --batch-rows 500000 ;;
            src/classify_author_ethnicity.py) set -- "$@" --batch-rows 32768 --cache-size 8000000 ;;
            src/merge_study_data.py) set -- "$@" "${duckdb_args[@]}" --workers 4 ;;
        esac
    fi
    if "$dry_run"; then
        printf 'Would build %s with:' "$output"
        printf ' %q' poetry run python "$@"
        printf '\n'
        return
    fi

    printf 'Building %s\n' "$output"
    poetry run python "$@"
    if [[ ! -f "$output" ]]; then
        printf 'Producer finished without writing %s\n' "$output" >&2
        return 1
    fi
}

run_if_missing "$doi_list" "$citations" -- \
    utils/export_column.py "$citations" doi "$doi_list"
run_if_missing "$enrichment_dois" "$citations" -- src/list_dois_needing_author_data.py
run_if_missing "$openalex_authors" "$enrichment_dois" -- src/fetch_openalex_authors.py
run_if_missing "$orcids" "$citations" "$openalex_authors" -- src/extract_orcids.py
run_if_missing "$authors" "$citations" "$openalex_authors" "$orcids" -- src/merge_authors.py
if ! "$dry_run" && [[ ! -f "$excluded_dois" ]]; then
    printf 'Author merge finished without writing %s\n' "$excluded_dois" >&2
    exit 1
fi
run_if_missing "$gender" "$authors" -- src/classify_author_gender.py
run_if_missing "$ethnicity" "$authors" -- src/classify_author_ethnicity.py
run_if_missing "$diversity" "$gender" "$ethnicity" -- src/compute_diversity.py
run_if_missing "$fields" "$doi_list" "$field_dictionary" -- src/map_openalex_fields.py
run_if_missing "$study_data" "$citations" "$authors" "$excluded_dois" "$diversity" \
    "$fields" "$field_dictionary" -- src/merge_study_data.py
