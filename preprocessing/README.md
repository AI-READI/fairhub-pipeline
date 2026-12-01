# Preprocessing

These steps prepare raw device exports before the main processing pipeline runs. There is one folder per modality that needs it.

| Folder             | Modality                   | What it does                                                                                                                                                                                                                                               |
| ------------------ | -------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `garmin/`          | Garmin                     | `zip_garmin_and_pool.py` zips each participant's raw upload in Azure and pools it into `pooled-data/FitnessTracker`, where `garmin/garmin_pipeline.py` reads it. `pilot_zip_garmin_and_pool.py` is the same step for the `AI-READI/Stanford-Test` project. |
| `topcon/`          | Topcon Maestro2 / Triton   | `maestro2-triton.ps1` runs Topcon's `DicomOctExport.exe` on every raw `.fda` file and writes one output folder for each scan. Its output is the input to `topcon/process_topcon.py`.                                                                       |
| `cirrus/`          | Zeiss Cirrus               | `cirrus.ps1` runs Zeiss's DICOM wrapper (Java with the MATLAB Runtime) on each raw export folder. Its output is the input to `cirrus/process_cirrus.py`.                                                                                                   |
| `spectralis_octa/` | Heidelberg Spectralis OCTA | Batch wrapper around Heidelberg's SP-X DICOM converter, plus notebooks to repair a broken `DICOMDIR`. See [its README](spectralis_octa/README.md).                                                                                                         |

The Topcon and Cirrus scripts each have a single data setting, `$DataRoot`. Raw exports are read from `<DataRoot>/<device>/raw` and written to `<DataRoot>/<device>/input`, which is where the processing step reads from. Forward-slash paths work on Windows too (for example `D:/data`).

The Spectralis OCTA wrapper takes its input and output folders as arguments. Use `<DATA_ROOT>/spectralis_octa/raw` and `<DATA_ROOT>/spectralis_octa/input` to match the processing step. The Garmin scripts work directly in Azure storage.

The vendor tools (the Topcon, Zeiss and Heidelberg converters) are proprietary and aren't included in this repository. Install them locally and set their locations, which are the other placeholders at the top of each script.

The PowerShell scripts are written for the Windows workstations that held the raw exports.
