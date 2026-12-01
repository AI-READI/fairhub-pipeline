"""Combine the CSVs written by qc/dicom_study_date_qc.py across multiple runs.

Usage:
    python qc/combine_study_date_qc.py

Set CSV_FOLDER and OUTPUT_DIR below before running.

Reads every dicom_files-<suffix>.csv and dicom_files_unique-<suffix>.csv in
CSV_FOLDER and writes:

    dicom_files_combined.csv         all file rows from every run, plus source_csv
    dicom_files_unique_combined.csv  unique (patient_id, study_date) pairs across
                                     all runs, with total file_count and the
                                     source CSVs each pair was seen in
"""

import csv
import glob
import os
from collections import defaultdict

CSV_FOLDER = "qc_out"
OUTPUT_DIR = "qc_out"


def read_rows(path):
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def main():
    files_csvs = sorted(glob.glob(os.path.join(CSV_FOLDER, "dicom_files-*.csv")))
    unique_csvs = sorted(
        glob.glob(os.path.join(CSV_FOLDER, "dicom_files_unique-*.csv"))
    )
    print(f"Found {len(files_csvs)} file CSVs and {len(unique_csvs)} unique CSVs")

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    files_out = os.path.join(OUTPUT_DIR, "dicom_files_combined.csv")
    unique_out = os.path.join(OUTPUT_DIR, "dicom_files_unique_combined.csv")

    total = 0
    with open(files_out, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(
            [
                "source_csv",
                "file_path",
                "patient_id",
                "study_date",
                "error",
            ]
        )
        for path in files_csvs:
            source = os.path.basename(path)
            for row in read_rows(path):
                writer.writerow(
                    [
                        source,
                        row["file_path"],
                        row["patient_id"],
                        row["study_date"],
                        row["error"],
                    ]
                )
                total += 1

    counts = defaultdict(int)
    sources = defaultdict(set)
    for path in unique_csvs:
        for row in read_rows(path):
            key = (row["patient_id"], row["study_date"])
            counts[key] += int(row["file_count"])
            sources[key].add(os.path.basename(path))

    with open(unique_out, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(
            ["patient_id", "study_date", "file_count", "csv_count", "source_csvs"]
        )
        for key in sorted(counts):
            writer.writerow(
                [*key, counts[key], len(sources[key]), "; ".join(sorted(sources[key]))]
            )

    print(f"Combined file rows: {total}  Report: {files_out}")
    print(f"Unique patient_id/study_date rows: {len(counts)}  Report: {unique_out}")


if __name__ == "__main__":
    main()
