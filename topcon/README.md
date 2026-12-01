# Topcon Maestro2 and Triton: retinal photography, OCT and OCTA

Processes Topcon Maestro2 and Triton data into DICOM files: retinal photography (CFP, IR), structural OCT and OCTA (en face images, height maps and flow volumes). The two devices share one pipeline.

The raw `.fda` files are first exported to DICOM by Topcon's export tool; see [`preprocessing/topcon/`](../preprocessing/README.md).

| File                                        | Purpose                                                                                  |
| ------------------------------------------- | ---------------------------------------------------------------------------------------- |
| `process_topcon.py`                         | Entry point. Processes the Maestro2 and Triton input folders.                            |
| `process_topcon_per_batch_folder_output.py` | Variant that writes a separate output folder for each input batch                        |
| `imaging_maestro2_triton_root.py`           | Class that ties the organize, convert and metadata steps together                        |
| `imaging_maestro2_triton_organize.py`       | Sorts the exported files by protocol and laterality                                      |
| `imaging_maestro2_triton_converter.py`      | Sends each file type to its converter                                                    |
| `maestro2_triton_*_converter.py`            | One converter per output type: retinal photography, OCT, en face, height map and volume  |
| `imaging_maestro2_triton_metadata.py`       | Extracts the JSON metadata for each file                                                 |
| `DICOM_fix.ipynb`                           | Corrects the PatientID in already-converted files after a site requests an ID correction |
| `list_all_the_raw_TOPCON_id_and_name.py`    | Lists the PatientIDs in raw exports, to check them against the participant list          |
| `list_topcon_union_SD_IDs..ipynb`           | Compares the participant IDs across Maestro2 and Triton                                  |

Each run writes staged output folders: `step2_organized` (files sorted by protocol and laterality), `step3_converted_dicom` (standards-compliant DICOM) and `step4_final_structure` (dataset folder layout), with logs for each stage. Metadata and manifests are then built for all devices together; see [`retinal_common/`](../retinal_common/README.md).

This folder uses the shared modules in `retinal_common/`. Set `DATA_ROOT` at the top of `process_topcon.py` to the folder that holds your data. The script reads `<DATA_ROOT>/<device>/input` and writes `<DATA_ROOT>/<device>/output`, where `<device>` is `maestro2` or `triton` (the `-m` argument). Run it from the repository root once for each device:

```bash
uv run python topcon/process_topcon.py -m maestro2
uv run python topcon/process_topcon.py -m triton
```
