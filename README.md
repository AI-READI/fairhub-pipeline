# AI-READI data processing pipelines

This repository has the code used to process data collected in the AI-READI study into the standardized, released dataset.

Each data modality has its own top-level folder with its processing code. Modalities that need their raw exports prepared first also have a folder under `preprocessing/`.

| Modality                                      | Folder             | Entry point                                                                  | Preprocessing                    |
| --------------------------------------------- | ------------------ | ---------------------------------------------------------------------------- | -------------------------------- |
| CGM                                           | `cgm/`             | `cgm_pipeline.py`                                                            |                                  |
| ECG                                           | `ecg/`             | `ecg_root.py` (see `pipeline_demo_ecg.ipynb`)                                |                                  |
| Environmental sensor                          | `env_sensor/`      | `es_root.py` (see `pipeline_demo_env.ipynb`)                                 |                                  |
| Garmin                                        | `garmin/`          | `garmin_pipeline.py` (Azure input), `garmin_pipeline_local.py` (local input) | `preprocessing/garmin/`          |
| Retinal photography: iCare Eidon              | `eidon/`           | `process_eidon.py`                                                           |                                  |
| Retinal photography: Optomed Aurora           | `optomed/`         | `process_optomed.py`                                                         |                                  |
| Retinal imaging: Topcon Maestro2 / Triton     | `topcon/`          | `process_topcon.py`                                                          | `preprocessing/topcon/`          |
| Retinal imaging: Zeiss Cirrus                 | `cirrus/`          | `process_cirrus.py`                                                          | `preprocessing/cirrus/`          |
| Retinal imaging: Heidelberg Spectralis (OCT)  | `spectralis/`      | `process_spectralis.py`                                                      |                                  |
| Retinal imaging: Heidelberg Spectralis (OCTA) | `spectralis_octa/` | `process_spectralis_octa.py`, `create_manifest.py`                           | `preprocessing/spectralis_octa/` |
| Retinal imaging: Heidelberg Spectralis FLIO   | `flio/`            | `process_flio.py`                                                            |                                  |

The CGM, ECG and Garmin pipelines use Azure Data Lake storage. The retinal imaging pipelines run locally on the workstation that holds the raw device exports. The retinal imaging devices share code, post-processing notebooks (pooling, metadata, manifests, merging) and a compliance report, which are in `retinal_common/` (see [its README](retinal_common/README.md)).

## Repository layout

```text
.
├── cgm/
├── ecg/
├── env_sensor/
├── garmin/
├── eidon/
├── optomed/
├── topcon/
├── cirrus/
├── spectralis/
├── spectralis_octa/
├── flio/
├── retinal_common/        # shared retinal imaging code and post-processing notebooks
├── preprocessing/         # raw-export preparation, one folder per modality that needs it
├── publish_pipeline/      # dataset-level metadata (README, dataset_description, …) and DOI registration
├── qc/                    # QC: merged retinal manifests, DICOM PatientID/study dates, JPEG previews
├── utils/                 # shared helpers: Azure I/O, file maps, logging, timing
├── scripts/               # helper scripts (VM runner for CGM)
├── dev/                   # maintenance tooling used during data releases
│   ├── checks/            #   one-off audits of stored data and manifests
│   ├── cleanup/           #   removal of stray, duplicate or withdrawn files
│   └── dataset/           #   participants.tsv, file manifests, mini dataset
└── config.py              # environment configuration (reads .env)
```

Every folder above has its own `README.md` describing its files and how to run them.

## Running

Run the CGM, ECG, Garmin, Spectralis OCTA and `dev/` scripts as modules from the repository root, so that `config` and `utils` can be imported:

```bash
uv run python -m garmin.garmin_pipeline_local
uv run python -m spectralis_octa.process_spectralis_octa --input <in> --output <out>
uv run python -m dev.checks.check_manifest_paths
```

Run the other retinal imaging entry points directly. Each one adds `retinal_common/` to the import path itself:

```bash
uv run python eidon/process_eidon.py
```

## Data and participant identifiers

This repository has no participant data. Participant lists, manifests and reports that the scripts read or write are supplied at run time and are gitignored (`*.csv`, `*.tsv`, `*.xlsx`, `*_report.*`). Don't commit them.

## Getting started

### Prerequisites/Dependencies

You will need the following installed on your system:

- [mise](https://mise.jdx.dev/) — manages Python and uv versions

### Setup

1. Install project tooling (Python 3.12 + uv) via mise:

   ```bash
   mise trust # only needed the first time
   mise install
   ```

   mise will automatically create a virtual environment via uv (`uv_venv_auto = true`).

2. Install the dependencies:

   ```bash
   uv pip install -r requirements.txt
   uv run xxx.py  # Always use 'uv run' — never bare 'python xxx.py'
   ```

3. Add your environment variables. An example is provided at `.env.example`

   ```bash
   cp .env.example .env
   ```

   Make sure to update the values in `.env` to match your local setup.

4. Format the code:

   ```bash
   poe format_with_isort
   poe format_with_black
   ```

   You can also run `poe format` to run both commands at once.

5. Check the code quality:

   ```bash
   poe typecheck
   poe pylint
   poe flake8
   ```

   You can also run `poe lint` to run all three commands at once.

6. To start the local server, run:

   ```bash
   poe init # pick python
   poe dev
   ```

   This runs `func start` with the `--python` flag.

7. To run code with Python GIL disabled, run:

   ```bash
   uv run python -X gil=0 -m garmin.garmin_pipeline_local
   ```

## License

This work is licensed under
[MIT](https://opensource.org/licenses/mit). See [LICENSE](https://github.com/AI-READI/pipeline/blob/main/LICENSE) for more information.

## Funding

This work was supported by grant 1OT2OD032644 from The National Institutes of Health (NIH).

## How to cite

If you use this code, please cite this repository following the instructions in the [CITATION.cff](CITATION.cff) file.
