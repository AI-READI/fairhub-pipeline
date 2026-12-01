# publish_pipeline

Generates the dataset-level files that are published with each release, and registers the dataset DOI.

Most of the metadata is read from the FAIRhub study database (connection settings in `.env`), and the outputs are uploaded to the release's metadata folder in Azure storage. Outputs are validated with [pyfairdatatools](https://pypi.org/project/pyfairdatatools/) where a schema exists.

| File                                                           | Output                                                                           |
| -------------------------------------------------------------- | -------------------------------------------------------------------------------- |
| `generate_high_level_metadata/generate_dataset_description.py` | `dataset_description.json`                                                       |
| `generate_high_level_metadata/generate_study_description.py`   | `study_description.json`                                                         |
| `generate_high_level_metadata/generate_readme.py`              | Dataset `README.md`                                                              |
| `generate_high_level_metadata/generate_changelog.py`           | `CHANGELOG.md`                                                                   |
| `generate_high_level_metadata/generate_license.py`             | `license.txt`                                                                    |
| `generate_high_level_metadata/generate_datatype_dictionary.py` | `datatype_description.yaml`, built from the data type folders present in storage |
| `generate_high_level_metadata/generate_discovery_metadata.py`  | `discovery.md`, the discovery metadata                                           |
| `register_doi/register_doi.py`                                 | Registers or updates the dataset DOI with DataCite                               |

Run the scripts as modules from the repository root, for example:

```bash
uv run python -m publish_pipeline.generate_high_level_metadata.generate_readme
```
