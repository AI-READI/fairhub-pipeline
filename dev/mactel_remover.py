"""Delete selected participant ID folders from the dataset in the stage-one container.

Finds participant ID folders whose names match SELECT_PATTERN within the
first MAX_DEPTH levels of each modality under DATASET_ROOT and deletes them.
There is no holding copy: with DRY_RUN = False the folders are gone for good.

Run with DRY_RUN = True first and check the list it prints.
"""

import posixpath
import re

import azure.storage.filedatalake as azurelake  # type: ignore
from azure.core.exceptions import AzureError
import config

container_name = "final-container"
DATASET_ROOT = "Final"

MODALITIES = [
    "retinal_flio",
    "retinal_oct",
    "retinal_octa",
    # "..."
]

MAX_DEPTH = 3                                  # modality / type / device
ID_PATTERN = re.compile(r"^\d{4}$")            # any participant ID folder
SELECT_PATTERN = re.compile(r"^[369]\d{3}$")   # IDs to delete

DRY_RUN = False   # True = preview only, nothing is deleted


def list_subdirs(fsc, path):
    """Return the names of the folders directly under path."""
    return [
        posixpath.basename(p.name)
        for p in fsc.get_paths(path=path, recursive=False)
        if p.is_directory
    ]


def scan(fsc, modality):
    """Return selected ID folders for one modality, relative to DATASET_ROOT."""
    selected = []
    stack = [(modality, 1)]

    while stack:
        rel, depth = stack.pop()
        print(f"   listing {rel}", flush=True)
        for name in list_subdirs(fsc, posixpath.join(DATASET_ROOT, rel)):
            child = posixpath.join(rel, name)
            if ID_PATTERN.match(name):
                if SELECT_PATTERN.match(name):
                    selected.append(child)
            elif depth < MAX_DEPTH:
                stack.append((child, depth + 1))

    return selected


def delete_ids(fsc, selected):
    """Delete each selected ID folder, or only list it when DRY_RUN is on."""
    print(f"Processing {len(selected)} ID folder(s)", flush=True)
    deleted = failed = 0

    for rel in sorted(selected):
        path = posixpath.join(DATASET_ROOT, rel)

        if DRY_RUN:
            print(f"   [DRY]  would delete {rel}", flush=True)
            continue

        try:
            fsc.get_directory_client(path).delete_directory()
            deleted += 1
            print(f"   [DEL]  {rel}", flush=True)
        except AzureError as e:
            failed += 1
            print(f"   [FAIL] {rel}: {e}", flush=True)

    print(f"Done. deleted: {deleted}, failed: {failed}\n")


def confirm(count):
    """Ask for a typed confirmation before a real delete."""
    answer = input(f"Permanently delete {count} folder(s)? Type DELETE to continue: ")
    return answer.strip() == "DELETE"


def main():
    print("Connecting to Azure Data Lake Storage...")
    fsc = azurelake.FileSystemClient.from_connection_string(
        config.AZURE_STORAGE_PRODUCTION_DANGEROUS_CONNECTION_STRING,
        file_system_name=container_name,
    )
    print("Connected.\n")

    print(f"Dataset: {container_name}/{DATASET_ROOT}")
    print(f"DRY_RUN = {DRY_RUN}\n", flush=True)

    selected = []
    for modality in MODALITIES:
        print(f"Scanning {modality}...", flush=True)
        if not fsc.get_directory_client(posixpath.join(DATASET_ROOT, modality)).exists():
            print(f"[WARN] {modality} not found, skipped", flush=True)
            continue
        found = scan(fsc, modality)
        print(f"   -> {len(found)} selected in {modality}\n", flush=True)
        selected += found

    ids = sorted({posixpath.basename(rel) for rel in selected})
    print(f"Selected IDs ({len(ids)}): {', '.join(ids) or 'none'}\n")

    if not selected:
        print("Nothing to delete.")
        return

    if not DRY_RUN and not confirm(len(selected)):
        print("Cancelled. Nothing was deleted.")
        return

    delete_ids(fsc, selected)

    if DRY_RUN:
        print("DRY_RUN is on: nothing was deleted.")


if __name__ == "__main__":
    main()