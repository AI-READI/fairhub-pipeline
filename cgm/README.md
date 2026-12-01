# CGM (continuous glucose monitoring)

Converts Dexcom G6 CSV exports into standardized JSON (Open mHealth format, timestamps in UTC). It also builds the CGM manifest and runs QC.

Output goes to `wearable_blood_glucose/continuous_glucose_monitoring/dexcom_g6/<participant>/` in the dataset.

| File                     | Purpose                                                                                                                                               |
| ------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------- |
| `cgm_pipeline.py`        | Pipeline entry point. Reads the raw exports from a local folder and converts each participant's file. It writes the outputs, manifest and QC results. |
| `cgm_pipeline-remote.py` | The same pipeline, but it reads its input from Azure (`pooled-data/CGM`)                                                                              |
| `cgm.py`                 | Converts one CSV to standardized JSON, including timezone → UTC conversion                                                                            |
| `cgm_manifest.py`        | Builds the manifest (sampling extent for each file)                                                                                                   |
| `cgm_sanity.py`          | Sanity checks on the converted JSON: bad dates, negative glucose values, duplicate records                                                            |
| `cgm_qc.py`              | QC summaries: min/max values and histograms                                                                                                           |

Both pipelines use Azure Data Lake (configured in `.env`) to track which files have been processed and to store the QC output and manifest. Run them from the repository root:

```bash
uv run python -m cgm.cgm_pipeline
```
