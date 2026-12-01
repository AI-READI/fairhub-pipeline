# ECG

Converts 12-lead ECG XML exports from the Philips PageWriter TC30 into WFDB format (`.hea` header and `.dat` signal files). It also extracts metadata and creates data plots.

Output goes to `cardiac_ecg/` in the dataset.

| File                               | Purpose                                                                                                                                     |
| ---------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------- |
| `ecg_pipeline.py`                  | Pipeline entry point. Reads raw XML from Azure (`pooled-data/ECG`), converts each file, and writes WFDB files, data plots and the manifest. |
| `ecg_root.py`                      | `ECG` class with the `convert`, `metadata` and `dataplot` operations                                                                        |
| `ecg_converter.py`                 | Parses the Philips XML and writes WFDB                                                                                                      |
| `ecg_metadata.py`                  | Metadata extraction from the converted records                                                                                              |
| `ecg_dataplot.py`                  | Plots for visual QC                                                                                                                         |
| `ecg_standards.py`, `ecg_utils.py` | Shared definitions and helpers                                                                                                              |
| `pipeline_demo_ecg.ipynb`          | Walk-through of converting a single file                                                                                                    |

Run the pipeline from the repository root (Azure access is configured in `.env`):

```bash
uv run python -m ecg.ecg_pipeline
```
