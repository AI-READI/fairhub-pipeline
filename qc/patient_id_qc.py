"""Scan a folder of DICOM files and report any with an invalid PatientID.

A valid PatientID looks like AIREADI-xxxx, where xxxx is four digits and the
first digit is one of 1, 2, 4, 5, 7 or 8.

Usage:
    python qc/patient_id_qc.py [-o report.csv] [-u unique.csv] [-w workers]

Set INPUT_FOLDER below to the root folder containing the DICOM files.

Writes two CSVs: every flagged file, and the deduplicated set of
(patient_id, patient_name, birth_date, study_date, study_time) rows among
those flagged files.
"""

import argparse
import csv
import os
import re
from multiprocessing import Pool

import pydicom
from pydicom.errors import InvalidDicomError
from tqdm import tqdm

# Folder of DICOM files to scan (searched recursively). Set it before running.
INPUT_FOLDER = "/path/to/data"

VALID_PATIENT_ID = re.compile(r"^AIREADI-[124578]\d{3}$")


def iter_files(root):
    for dirpath, _, filenames in os.walk(root):
        for name in filenames:
            yield os.path.join(dirpath, name)


def check_file(path):
    """Return (patient_id, patient_name, birth_date, study_date, study_time, issue),
    or None if valid.

    Returns None for files that are not DICOM so they are skipped silently.
    """
    try:
        ds = pydicom.dcmread(
            path,
            stop_before_pixels=True,
            defer_size="1 KB",
            specific_tags=[
                "PatientID",
                "PatientName",
                "PatientBirthDate",
                "StudyDate",
                "StudyTime",
            ],
        )
    except InvalidDicomError:
        return None
    except Exception as e:
        return "", "", "", "", "", f"read error: {e}"

    patient_name = str(ds.get("PatientName", ""))
    birth_date = str(ds.get("PatientBirthDate", ""))
    study_date = str(ds.get("StudyDate", ""))
    study_time = str(ds.get("StudyTime", ""))
    patient_id = ds.get("PatientID")
    if patient_id is None:
        return "", patient_name, birth_date, study_date, study_time, "missing PatientID"

    patient_id = str(patient_id)
    if not VALID_PATIENT_ID.match(patient_id):
        return (
            patient_id,
            patient_name,
            birth_date,
            study_date,
            study_time,
            "invalid format",
        )

    return None


def check_file_with_path(path):
    result = check_file(path)
    return None if result is None else (path, *result)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "-o",
        "--output",
        default="invalid_patient_ids.csv",
        help="CSV report path (default: invalid_patient_ids.csv)",
    )
    parser.add_argument(
        "-u",
        "--unique-output",
        default="invalid_patient_ids_unique.csv",
        help="Deduplicated patient_id/patient_name/birth_date/study_date/study_time "
        "CSV path "
        "(default: invalid_patient_ids_unique.csv)",
    )
    parser.add_argument(
        "-w",
        "--workers",
        type=int,
        default=os.cpu_count(),
        help="Number of worker processes (default: CPU count)",
    )
    args = parser.parse_args()

    print("Input folder:", INPUT_FOLDER)
    files = list(iter_files(INPUT_FOLDER))
    print("Total files:", len(files))

    invalid = 0
    unique = set()
    with open(args.output, "w", newline="") as f, Pool(args.workers) as pool:
        writer = csv.writer(f)
        writer.writerow(
            [
                "file_path",
                "patient_id",
                "patient_name",
                "birth_date",
                "study_date",
                "study_time",
                "issue",
            ]
        )

        results = pool.imap_unordered(check_file_with_path, files, chunksize=256)
        for row in tqdm(results, total=len(files)):
            if row is not None:
                writer.writerow(row)
                invalid += 1
                unique.add(row[1:6])

    with open(args.unique_output, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(
            ["patient_id", "patient_name", "birth_date", "study_date", "study_time"]
        )
        writer.writerows(sorted(unique))

    print(f"Done. Invalid: {invalid}  Report: {args.output}")
    print(f"Unique patient/study rows: {len(unique)}  Report: {args.unique_output}")


if __name__ == "__main__":
    main()
