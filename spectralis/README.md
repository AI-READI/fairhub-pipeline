# Heidelberg Spectralis: retinal photography and OCT

Processes Heidelberg Spectralis exports into infrared (IR) retinal photography and structural OCT DICOM files. It handles both the optic nerve head (`onh`) and posterior pole (`ppol`) protocols.

Spectralis OCTA has its own pipeline in [`spectralis_octa/`](../spectralis_octa/README.md).

| File                                        | Purpose                                                                                                                  |
| ------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------ |
| `process_spectralis.py`                     | Entry point                                                                                                              |
| `imaging_spectralis_root.py`                | Class that ties the organize, convert and metadata steps together                                                        |
| `imaging_spectralis_organize.py`            | Sorts files by protocol and laterality                                                                                   |
| `imaging_spectralis_converter.py`           | Sends each file to the converter for its protocol                                                                        |
| `spectralis_onh_*.py, spectralis_ppol_*.py` | Converters for the optic nerve head and posterior pole protocols: OCT, retinal photography and the OCT functional groups |
| `imaging_spectralis_metadata.py`            | Extracts the JSON metadata for each file                                                                                 |

Each run writes staged output folders: `step2_organized` (files sorted by protocol and laterality), `step3_converted_dicom` (standards-compliant DICOM) and `step4_final_structure` (dataset folder layout), with logs for each stage. Metadata and manifests are then built for all devices together; see [`retinal_common/`](../retinal_common/README.md).

This folder uses the shared modules in `retinal_common/`. Set `DATA_ROOT` at the top of `process_spectralis.py` to the folder that holds your data. The script reads `<DATA_ROOT>/spectralis/input` and writes `<DATA_ROOT>/spectralis/output`. Run it from the repository root:

```bash
uv run python spectralis/process_spectralis.py
```
