# Garmin (wearable activity monitor)

Converts Garmin Vivosmart 5 FIT files into standardized JSON based on Open mHealth schemas, with one output for each data type:

- heart rate
- oxygen saturation
- physical activity
- physical activity calories
- respiratory rate
- sleep stages
- stress

Output goes to `wearable_activity_monitor/<data type>/garmin_vivosmart5/` in the dataset.

| File                                              | Purpose                                                                                                                        |
| ------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------ |
| `garmin_pipeline.py`                              | Pipeline entry point that reads pooled zip archives from Azure (`pooled-data/FitnessTracker`)                                  |
| `garmin_pipeline_local.py`                        | The same conversion, but it reads unzipped participant folders from a local folder. Azure is still used for tracking and logs. |
| `garmin_deduplicate.py`                           | Removes duplicate copies of Monitor FIT files before conversion                                                                |
| `garmin_deduplicate_parallel.py`                  | Parallel version of the deduplication step                                                                                     |
| `Garmin_Read_Activity.py`, `Garmin_Read_Sleep.py` | Read FIT files and write intermediate CSV                                                                                      |
| `standard_*.py`                                   | Convert the intermediate CSV to standardized JSON, one script per data type                                                    |
| `metadata.py`                                     | Builds the manifest (sampling duration and related fields)                                                                     |
| `garmin_sanity.py`                                | Sanity checks on the converted JSON                                                                                            |
| `0_fit_to_csv.sh`, `1_csv_standard_to_json.sh`    | Standalone shell versions of the FIT → CSV and CSV → JSON steps. Edit their paths before use.                                  |

Raw uploads are zipped and pooled first by `preprocessing/garmin/`. Run the pipelines from the repository root:

```bash
uv run python -m garmin.garmin_pipeline_local
```
