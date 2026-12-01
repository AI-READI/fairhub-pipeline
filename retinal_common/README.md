# Retinal imaging: shared code and post-processing

The retinal imaging pipelines convert raw device exports from the study sites into standardized DICOM files, JSON metadata and manifest TSVs. Each device has its own top-level folder, plus one under `preprocessing/` where it needs one. This folder holds what they share.

| Device                       | Preprocessing                              | Processing entry point                                      |
| ---------------------------- | ------------------------------------------ | ----------------------------------------------------------- |
| iCare Eidon                  |                                            | `eidon/process_eidon.py`                                    |
| Optomed Aurora               |                                            | `optomed/process_optomed.py`                                |
| Topcon Maestro2 / Triton     | `preprocessing/topcon/maestro2-triton.ps1` | `topcon/process_topcon.py`                                  |
| Zeiss Cirrus                 | `preprocessing/cirrus/cirrus.ps1`          | `cirrus/process_cirrus.py`                                  |
| Heidelberg Spectralis (OCT)  |                                            | `spectralis/process_spectralis.py`                          |
| Heidelberg Spectralis (OCTA) | `preprocessing/spectralis_octa/`           | `spectralis_octa/` ([README](../spectralis_octa/README.md)) |
| Heidelberg Spectralis FLIO   |                                            | `flio/process_flio.py`                                      |

## Contents

```text
retinal_common/
├── imaging_utils.py              # shared helpers used by every device
├── imaging_classifying_rules.py  # rules that sort files by protocol and laterality
├── imaging_standards.py          # dataset folder and naming standards
├── organize_utils.py             # pooling, filtering, DICOM listing and comparison helpers
├── manifest_creation.py          # manifests for each modality, built from the device metadata modules
├── compliance_rules.py           # DICOM compliance rules
├── compliance_report.py
├── create_compliance_report.py   # entry point for the compliance report
├── nested_structure_excel.py
├── compare.py                    # compare two output folders (paths and DICOM contents)
├── notebooks/                    # cross-device post-processing
└── environment_aireadi_2025.yml  # conda environment used for the release processing
```

## Workflow

1. **Preprocess** vendor exports for the devices that need it (`preprocessing/<device>/`).
2. **Convert each device** with `<device>/process_<device>.py`. Each run writes staged output folders, with logs for each stage:
   - `step2_organized`: files sorted by protocol and laterality
   - `step3_converted_dicom`: conversion to standards-compliant DICOM
   - `step4_final_structure`: files placed in the dataset folder layout

   FLIO has one extra stage, so its final structure is `step5_final_structure`.

3. **Post-process** with `notebooks/post_processing.ipynb`:
   1. Pool the new output with the previous release for each device.
   2. Generate the JSON metadata for each file.
   3. Build the manifests for each modality (`retinal_photography`, `retinal_oct`, `retinal_octa`, `retinal_flio`).
   4. Merge all devices into the final dataset and manifests.
4. **QC**:
   - `create_compliance_report.py` for DICOM compliance
   - `qc/patient_id_qc.py`, `qc/dicom_study_date_qc.py` and `qc/combine_study_date_qc.py` for PatientID format and study-date consistency
   - `qc/retinal_jpg_qc.py` for JPEG previews of retinal photographs, for visual review by the sites

Spectralis OCTA follows its own preprocess → process → manifest sequence. See [`../spectralis_octa/README.md`](../spectralis_octa/README.md).

## Data folder layout

Every retinal imaging script and notebook has a single setting, `DATA_ROOT`, near the top. Set it to the folder that holds your data. All input and output paths are derived from it using this layout:

```text
<DATA_ROOT>/
├── <device>/          # eidon, optomed, maestro2, triton, cirrus, spectralis, spectralis_octa, flio
│   ├── raw/           # vendor exports, for devices that need preprocessing
│   ├── input/         # input to processing (the raw exports, or the preprocessing output)
│   ├── output/        # processing output: step2_organized/, step3_converted_dicom/, step4_final_structure/, logs/
│   ├── past_year/     # previous release, pooled with the new output during post-processing
│   └── final/         # pooled result for the device
└── temp/              # working space for the Spectralis OCTA pipeline
```

The proprietary vendor converters used in `preprocessing/` are configured separately, next to `DATA_ROOT` in those scripts.

## Inputs not distributed with this repository

Some inputs contain participant identifiers or are proprietary, so they are not in this repository. Supply them locally:

- **Participant lists and the removal list** used in `notebooks/post_processing.ipynb` and `notebooks/mactel_post_processing.ipynb`. They're expected under `retinal_common/info/`.
- **`flio_uid_data.json`**: per-participant, per-eye DICOM UID roots used by `flio/process_flio.py`. It's expected at `flio/flio_uid_data.json`.
- **Vendor converters**: Heidelberg's `SP-X_DICOM_Converter.exe` (see `preprocessing/spectralis_octa/`), and the Topcon and Zeiss export tools called by `preprocessing/topcon/` and `preprocessing/cirrus/`.

These paths are gitignored so they can't be committed by accident.

## Running

Install the repository's dependencies (see the root README), then run an entry point directly:

```bash
uv run python eidon/process_eidon.py
```

Each entry point adds `retinal_common/` to the import path itself. `manifest_creation.py` adds the device folders it needs.
