# iCare Eidon: retinal photography

Processes iCare Eidon exports into retinal photography DICOM files: color fundus (CFP), fundus autofluorescence (FAF) and infrared (IR).

| File                                             | Purpose                                                                   |
| ------------------------------------------------ | ------------------------------------------------------------------------- |
| `process_eidon.py`                               | Entry point                                                               |
| `imaging_eidon_retinal_photography_root.py`      | `Eidon` class that ties the organize, convert and metadata steps together |
| `imaging_eidon_retinal_photography_organize.py`  | Sorts files by protocol and laterality                                    |
| `imaging_eidon_retinal_photography_converter.py` | Converts files to standards-compliant DICOM                               |
| `imaging_eidon_retinal_photography_metadata.py`  | Extracts the JSON metadata for each file                                  |

Each run writes staged output folders: `step2_organized` (files sorted by protocol and laterality), `step3_converted_dicom` (standards-compliant DICOM) and `step4_final_structure` (dataset folder layout), with logs for each stage. Metadata and manifests are then built for all devices together; see [`retinal_common/`](../retinal_common/README.md).

This folder uses the shared modules in `retinal_common/`. Set `DATA_ROOT` at the top of `process_eidon.py` to the folder that holds your data. The script reads `<DATA_ROOT>/eidon/input` and writes `<DATA_ROOT>/eidon/output`. Run it from the repository root:

```bash
uv run python eidon/process_eidon.py
```
