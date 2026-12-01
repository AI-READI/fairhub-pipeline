"""Scan a folder for .dcm files and report each file's PatientID and StudyDate.

Usage:
    python qc/dicom_study_date_qc.py [-w workers]

Set INPUT_FOLDER and OUTPUT_DIR below before running.

Writes two CSVs, both ending in the same random suffix so the script can be run
on several folders without overwriting earlier results:

    dicom_files-<suffix>.csv         every .dcm file with its patient_id/study_date
    dicom_files_unique-<suffix>.csv  unique (patient_id, study_date) pairs

Combine the outputs of several runs with qc/combine_study_date_qc.py.
"""

import argparse
import csv
import os
import secrets
import string
from collections import Counter
from multiprocessing import Pool

import pydicom
from tqdm import tqdm

# Folder of DICOM files to scan (searched recursively). Set it before running.
INPUT_FOLDER = "/path/to/data"
OUTPUT_DIR = "qc_out"

SUFFIX_ALPHABET = string.ascii_lowercase + string.digits


def make_suffix(length=6):
    return "".join(secrets.choice(SUFFIX_ALPHABET) for _ in range(length))


def iter_dcm_files(root):
    for dirpath, _, filenames in os.walk(root):
        for name in filenames:
            if name.lower().endswith(".dcm"):
                yield os.path.join(dirpath, name)


def read_file(path):
    """Return (file_path, patient_id, study_date, error)."""
    try:
        ds = pydicom.dcmread(
            path,
            stop_before_pixels=True,
            defer_size="1 KB",
            specific_tags=["PatientID", "StudyDate"],
        )
    except Exception as e:
        return path, "", "", f"read error: {e}"

    patient_id = str(ds.get("PatientID", ""))
    study_date = str(ds.get("StudyDate", ""))
    return path, patient_id, study_date, ""


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "-w",
        "--workers",
        type=int,
        default=os.cpu_count(),
        help="Number of worker processes (default: CPU count)",
    )
    args = parser.parse_args()

    suffix = make_suffix()
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    files_csv = os.path.join(OUTPUT_DIR, f"dicom_files-{suffix}.csv")
    unique_csv = os.path.join(OUTPUT_DIR, f"dicom_files_unique-{suffix}.csv")

    print("Input folder:", INPUT_FOLDER)
    files = list(iter_dcm_files(INPUT_FOLDER))
    print("Total .dcm files:", len(files))

    errors = 0
    unique = Counter()
    with open(files_csv, "w", newline="") as f, Pool(args.workers) as pool:
        writer = csv.writer(f)
        writer.writerow(["file_path", "patient_id", "study_date", "error"])

        results = pool.imap_unordered(read_file, files, chunksize=256)
        for row in tqdm(results, total=len(files)):
            writer.writerow(row)
            if row[3]:
                errors += 1
            else:
                unique[(row[1], row[2])] += 1

    with open(unique_csv, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["patient_id", "study_date", "file_count"])
        for (patient_id, study_date), count in sorted(unique.items()):
            writer.writerow([patient_id, study_date, count])

    print(f"Done. Files: {len(files)}  Read errors: {errors}  Report: {files_csv}")
    print(f"Unique patient_id/study_date rows: {len(unique)}  Report: {unique_csv}")


if __name__ == "__main__":
    main()
