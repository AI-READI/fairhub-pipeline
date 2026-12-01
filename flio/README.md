# Heidelberg Spectralis FLIO: fluorescence lifetime imaging

Processes fluorescence lifetime imaging ophthalmoscopy (FLIO) exports into DICOM files. It produces one file for each eye and each wavelength channel (short and long).

Each FLIO measurement consists of a `.sdt` file and a `measurement_info.html` file.

| File                            | Purpose                                                                |
| ------------------------------- | ---------------------------------------------------------------------- |
| `process_flio.py`               | Entry point                                                            |
| `imaging_flio_root.py`          | Class that ties the organize, convert and metadata steps together      |
| `imaging_flio_organize.py`      | Pairs the `.sdt` and `.html` files and sorts them by laterality        |
| `imaging_flio_converter.py`     | Builds DICOM from the `.sdt` data and the HTML measurement information |
| `imaging_flio_converter_old.py` | Earlier version of the converter, kept for reference                   |
| `flio_reader.py`                | Reader for the Becker & Hickl `.sdt` format                            |
| `imaging_flio_metadata.py`      | Extracts the JSON metadata for each file                               |
| `flio_id_check.py`              | Flags `measurement_info.html` files with an invalid patient ID         |

**Not included:** `flio_uid_data.json`. It holds the DICOM UID roots for each participant and eye, and it is keyed by participant ID, so it isn't distributed. Place it next to `process_flio.py` before running.

FLIO has one extra stage, so its final structure is written to `step5_final_structure`.

Each run writes staged output folders: `step2_organized` (files sorted by protocol and laterality), `step3_converted_dicom` (standards-compliant DICOM) and `step4_final_structure` (dataset folder layout), with logs for each stage. Metadata and manifests are then built for all devices together; see [`retinal_common/`](../retinal_common/README.md).

This folder uses the shared modules in `retinal_common/`. Set `DATA_ROOT` at the top of `process_flio.py` to the folder that holds your data. The script reads `<DATA_ROOT>/flio/input` and writes `<DATA_ROOT>/flio/output`. Run it from the repository root:

```bash
uv run python flio/process_flio.py
```
