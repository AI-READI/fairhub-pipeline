# qc

Quality-control scripts run on the processed retinal imaging data before release.

## Merged-export manifest QC

These check the final retinal imaging manifests against the files in a merged dataset export.

| File                        | Checks                                                                                                                                                         |
| --------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `qc_retinal_photography.py` | `retinal_photography` manifest. Checks columns, null and duplicate IDs, that every file path exists, and that every DICOM file is listed in the manifest.      |
| `qc_retinal_oct.py`         | `retinal_oct` manifest. Checks columns, IDs, placeholder values and value ranges, and that every file path and reference path to retinal photography resolves. |
| `qc_retinal_octa.py`        | `retinal_octa` manifest. Same as above, across all OCTA file columns (flow cube, en face, segmentation) and their references to photography and OCT.           |
| `common.py`                 | Helpers shared by the three scripts above                                                                                                                      |

## DICOM-level QC

| File                       | Checks                                                                                                    |
| -------------------------- | --------------------------------------------------------------------------------------------------------- |
| `patient_id_qc.py`         | Flags DICOM files whose PatientID doesn't match the study's ID format                                     |
| `dicom_study_date_qc.py`   | Lists the PatientID and StudyDate of every DICOM file in a folder                                         |
| `combine_study_date_qc.py` | Combines `dicom_study_date_qc.py` results across runs, to find participants with inconsistent study dates |
| `retinal_jpg_qc.py`        | Converts retinal photographs to JPEG so the sites can review them visually                                |

Each script has a single path setting at the top of the file: `DEFAULT_ROOT` in `common.py` (or `--root`) for the manifest checks, `INPUT_FOLDER` for the DICOM scanners, and `DATA_ROOT` for `retinal_jpg_qc.py`. The CSV reports they write can contain participant IDs, so the repository's `.gitignore` excludes them.
