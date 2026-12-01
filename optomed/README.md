# Optomed Aurora: retinal photography

Processes Optomed Aurora exports into color fundus photography (CFP) DICOM files.

| File                                               | Purpose                                                                                                                          |
| -------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------- |
| `process_optomed.py`                               | Entry point                                                                                                                      |
| `imaging_optomed_retinal_photography_root.py`      | Class that ties the organize, convert and metadata steps together                                                                |
| `imaging_optomed_retinal_photography_organize.py`  | Sorts files by protocol and laterality. Files missing critical information, such as laterality, are set aside for manual review. |
| `imaging_optomed_retinal_photography_converter.py` | Converts files to standards-compliant DICOM                                                                                      |
| `imaging_optomed_retinal_photography_metadata.py`  | Extracts the JSON metadata for each file                                                                                         |

Each run writes staged output folders: `step2_organized` (files sorted by protocol and laterality), `step3_converted_dicom` (standards-compliant DICOM) and `step4_final_structure` (dataset folder layout), with logs for each stage. Metadata and manifests are then built for all devices together; see [`retinal_common/`](../retinal_common/README.md).

This folder uses the shared modules in `retinal_common/`. Set `DATA_ROOT` at the top of `process_optomed.py` to the folder that holds your data. The script reads `<DATA_ROOT>/optomed/input` and writes `<DATA_ROOT>/optomed/output`. Run it from the repository root:

```bash
uv run python optomed/process_optomed.py
```
