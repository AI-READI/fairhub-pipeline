# dev

Maintenance tooling used while preparing data releases. These scripts aren't part of the processing pipelines. Most work against the Azure Data Lake containers configured in `.env`. Run them as modules from the repository root, for example:

```bash
uv run python -m dev.checks.check_manifest_paths
```

## checks/

One-off audits of stored data and manifests, used to find problems before a release. Examples:

- confirming that every file listed in a manifest exists, and every file is listed
- finding participant folders that aren't on the participant list
- comparing participant IDs across devices
- checking that DICOM study dates are consistent
- scanning for anything that looks like a birthdate

## cleanup/

Scripts that remove files from storage. Examples:

- stray folders that don't match a participant ID
- duplicate or withdrawn files listed in a review
- `.DS_Store` files
- rows in a manifest whose files were removed

These delete data, so read a script and its input list before running it.

## dataset/

Builds dataset-level files and derived datasets. Examples:

- `participants.tsv` and the file manifests (`generate_participants_tsv.py`, `participant_tsv_file_manifest.py`)
- a small sample dataset for a given list of participants (`mini_dataset.py`)
- listings and downloads of folders in storage (`generate_folder_paths.py`, `download_folder.py`)
- `viz.json` summary data generated from `participants.tsv` (`visualization.py`)

Participant lists, reports and other inputs and outputs of these scripts can contain participant IDs. They are supplied at run time and are excluded by `.gitignore`.
