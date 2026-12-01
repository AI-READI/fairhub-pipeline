# Heidelberg Spectralis OCTA

This folder has the workflow for Heidelberg Spectralis OCTA exports. It produces retinal photography (IR), structural OCT and OCTA DICOM files, plus their manifests.

The workflow has three steps. Run them in this order.

## 1. Preprocess: vendor DICOM conversion

[`preprocessing/spectralis_octa/`](../preprocessing/spectralis_octa/README.md) batch-runs Heidelberg's `SP-X_DICOM_Converter.exe` over the raw export folders. Each batch's DICOM output goes in a `converted/` subfolder.

The converter is proprietary and is not included here. See the preprocessing README for how to provide it.

## 2. Process: organize and standardize

`process_spectralis_octa.py` takes the converted batches and:

1. reads each DICOM file
2. classifies it as IR photography, OCT or OCTA component (`spectralis_organize_files.py`)
3. renames it to the dataset naming convention
4. writes it into the dataset folder layout (`retinal_photography/`, `retinal_oct/`, `retinal_octa/`)

Unlike the other retinal imaging pipelines, this script uses the shared `config` and `utils` modules from the repository root. It also needs Azure Data Lake access, set in `.env` (see the root README), for three things:

- the file-processing map, which tracks which batches have already been processed
- the workflow logs
- the release participant list (the script downloads it but doesn't currently filter on it)

Run it from the **repository root** as a module, with Python 3.12 or later:

```bash
uv run python -m spectralis_octa.process_spectralis_octa --workers 4
```

Set `DATA_ROOT` at the top of the script. By default it reads `<DATA_ROOT>/spectralis_octa/input`, which is where the preprocessing step writes, and writes `<DATA_ROOT>/spectralis_octa/output`. `--input` and `--output` override these defaults. Temporary files go under `<DATA_ROOT>/temp`.

## 3. Manifest

`create_manifest.py` reads the processed DICOM files and writes JSON metadata and `manifest.tsv` files for each modality:

1. `retinal_photography`
2. `retinal_oct`, which references the photography files
3. `retinal_octa`, which links the flow cube, en face images, segmentation and the associated OCT and photography files

Set `DATA_ROOT` at the top of the script. It reads the processed files from `<DATA_ROOT>/spectralis_octa/output` and writes the manifests to `<DATA_ROOT>/spectralis_octa/manifests`. Then run:

```bash
python spectralis_octa/create_manifest.py
```
