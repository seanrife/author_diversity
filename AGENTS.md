# Author diversity study

Study the association between author-team ethnic diversity and scientific output quality. Use the number of citations received, including supporting and contrasting citations from scite.ai, as the study's proxy for research quality.

## Research priorities

This repository supports a research project. Prioritize scientific validity, reproducibility, and ease of review in every coding decision. Production deployment is outside the project's scope.

- Make readability the top priority when writing code. Use straightforward scripts and functions with explicit steps that researchers can follow and audit by hand, without AI assistance. Avoid clever shortcuts that obscure the logic.
- Document code as thoroughly as possible so future reviewers can understand and audit it by hand. Use docstrings and comments to explain what the code does, its inputs and outputs, the assumptions it relies on, and the reasons behind methodological choices and non-obvious transformations. Keep the documentation current as the code changes.
- Keep performance in mind. When an optimization would make the code harder to audit, weigh the measured performance gain against that cost and give readability priority.
- Keep assumptions, sample filters, and measurement choices visible in the analysis. Record the inputs and parameters needed to reproduce each result.

## Testing and validation

Prioritize errors that could silently change the findings. Keep tests simple enough for reviewers to see how the study variables are constructed. Avoid arbitrary coverage targets and elaborate test infrastructure.

- Write unit tests using small synthetic datasets with hand-checked answers. Cover diversity calculations, sample selection, and the treatment of missing or ambiguous demographic estimates.
- Validate the actual data on every pipeline run. Check for unexpected duplication or loss of papers during joins, distinguish missing citation counts from zeros, and verify that the exploratory, confirmatory, and holdout samples are mutually exclusive and reproducible.
- Check that Parquet exports preserve expected column types and missing values for analysis in R.

## Data and measurement

- Use existing libraries (nomquamgender and ethnicolr) to infer author gender and ethnicity from names. Describe the resulting categories as name-based estimates. Record the library versions, category definitions, and how uncertain or missing estimates are handled.
- Join supporting citation counts to papers by normalized DOI. Record when counts were retrieved and distinguish confirmed zero counts from missing records or failed lookups.
- Document how author-level estimates are combined into a paper-level diversity measure and how papers with incomplete author data are handled.

## Repository workflow

- The project developer owns decisions about which libraries to use, how to organize the project and where code belongs, and how the workflow is sequenced. Follow established decisions. When in doubt, ask the developer before choosing or changing an approach.
- Exercise independent judgment when reviewing the project developer's decisions. Point out clear errors directly and explain their consequences. When a decision may cause a problem, raise the specific concern, explain what is uncertain, and suggest a better approach when you see one.
- Get the project developer's permission before creating any new code file in the repository. Temporary files needed for one-off analyses are exempt and must be cleaned up afterward.
- By default, give the project developer the command to run newly written code. Execute it only when the project developer asks you to run it.
- Use the existing DOI list in `outputs/doi_list.parquet` when it covers the study sample. Check the schema before writing joins.
- Retrieve and process OpenAlex data in batches. Limit peak disk usage by accounting for the output, temporary files, and any on-disk spill that can coexist during a run. Release intermediate files as soon as they are no longer needed.
- Have every script clean up the temporary files and directories it creates on completion or failure. Preserve inputs and completed outputs.
- Follow the repository's Poetry setup and reuse the existing utilities in `utils/` where applicable.
- Have the data preparation pipeline write separate exploratory, confirmatory, and holdout datasets in Parquet format for import into R. The R analysis scripts will be added to this repository later.
