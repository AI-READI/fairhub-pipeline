# Zeiss Cirrus: retinal photography, OCT and OCTA

Processes Zeiss Cirrus data into DICOM files: retinal photography (IR), structural OCT and OCTA (en face images, height maps and flow volumes).

The raw exports are first converted by Zeiss's DICOM wrapper; see [`preprocessing/cirrus/`](../preprocessing/README.md).

| File                            | Purpose                                                                                                       |
| ------------------------------- | ------------------------------------------------------------------------------------------------------------- |
| `process_cirrus.py`             | Entry point                                                                                                   |
| `imaging_cirrus_root.py`        | `Cirrus` class that ties the organize, convert and metadata steps together                                    |
| `imaging_cirrus_organize.py`    | Sorts files by protocol and laterality                                                                        |
| `imaging_cirrus_converter.py`   | Sends each file type to its converter                                                                         |
| `cirrus_*_converter.py`         | One converter per output type: retinal photography, OCT, en face (flow and structural), height map and volume |
| `cirrus_*_functional_groups.py` | DICOM functional-group definitions used by the converters                                                     |
| `cirrus_utils.py`               | Cirrus-specific helpers                                                                                       |
| `imaging_cirrus_metadata.py`    | Extracts the JSON metadata for each file                                                                      |

Each run writes staged output folders: `step2_organized` (files sorted by protocol and laterality), `step3_converted_dicom` (standards-compliant DICOM) and `step4_final_structure` (dataset folder layout), with logs for each stage. Metadata and manifests are then built for all devices together; see [`retinal_common/`](../retinal_common/README.md).

This folder uses the shared modules in `retinal_common/`. Set `DATA_ROOT` at the top of `process_cirrus.py` to the folder that holds your data. The script reads `<DATA_ROOT>/cirrus/input` and writes `<DATA_ROOT>/cirrus/output`. Run it from the repository root:

```bash
uv run python cirrus/process_cirrus.py
```
