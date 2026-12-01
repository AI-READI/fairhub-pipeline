"""One-off check that Azure matches a file review: bad files gone, good files kept.

Reads a review CSV (status,device,study_date,file_path,reason) whose file_path
values are local paths like "G:\\dataset\\retinal_oct\\...\\7777\\file.dcm".
The local prefix is stripped and the rest is joined to root_folder to get the
path in the container. Every folder that holds a reviewed file is listed once,
and each file is found:
- at its expected path ("present"),
- under the same folder with the same file name at a different path
  ("present_elsewhere"), or
- not at all ("missing")

A bad file that is present (anywhere) or a good file that is not at its
expected path is flagged as a problem.
"""

import argparse
import csv
import posixpath

import azure.storage.filedatalake as azurelake  # type: ignore
import config

container_name = "stage-one"
# Folder the review paths are relative to once local_prefix is stripped
root_folder = "AI-READI/phase1+phase2+Year3/"
local_prefix = "G:\\dataset\\"

default_review_file = "7777_file_review.csv"
default_output_file = "file_review_check.csv"

# Review statuses this script checks, and the found states that are expected
# for each
expected_found = {
    "bad": {"missing"},
    "good": {"present"},
}


def to_container_path(local_path):
    """Turn a review path like "G:\\dataset\\a\\b.dcm" into its container path."""
    if not local_path.startswith(local_prefix):
        raise ValueError(f"Path does not start with {local_prefix!r}: {local_path}")

    relative = local_path[len(local_prefix) :].replace("\\", "/").lstrip("/")
    return root_folder + relative


def read_review(review_file):
    """Return (status, container path, reason) for every row in the review CSV."""
    with open(review_file, "r", encoding="utf-8", newline="") as f:
        rows = list(csv.DictReader(f))

    reviewed = []
    for row in rows:
        status = row["status"].strip().lower()
        if status not in expected_found:
            raise ValueError(f"Unknown status {row['status']!r}: {row['file_path']}")
        reviewed.append((status, to_container_path(row["file_path"]), row["reason"]))

    counts = {
        status: sum(1 for s, _, _ in reviewed if s == status)
        for status in expected_found
    }
    print(f"Read {len(rows)} row(s) from {review_file}: {counts}")
    return reviewed


def list_files(file_system_client, folder):
    """Return the full container path of every file under folder."""
    print(f"Fetching paths under {folder}...")
    paths = file_system_client.get_paths(path=folder, recursive=True)
    file_paths = {path.name for path in paths if not path.is_directory}
    print(f"Found {len(file_paths)} file(s).")
    return file_paths


def pipeline(review_file, output_file):
    """Report reviewed files whose presence in the container does not match."""
    reviewed = read_review(review_file)

    print("Connecting to Azure Data Lake Storage...")
    file_system_client = azurelake.FileSystemClient.from_connection_string(
        config.AZURE_STORAGE_PRODUCTION_DANGEROUS_CONNECTION_STRING,
        file_system_name=container_name,
    )
    print("Connected.")

    # List each folder holding a reviewed file once, keeping files by name so a
    # file that was moved within its folder is still caught
    file_paths = set()
    for folder in sorted({posixpath.dirname(path) for _, path, _ in reviewed}):
        try:
            file_paths |= list_files(file_system_client, folder + "/")
        except Exception as error:  # pylint: disable=broad-except
            # A deleted folder means none of its files are left
            print(f"Could not list {folder}: {error}")

    paths_by_name = {}
    for path in file_paths:
        paths_by_name.setdefault(posixpath.basename(path), []).append(path)

    results = []
    for status, path, reason in reviewed:
        if path in file_paths:
            found_paths = [("present", path)]
        else:
            moved = paths_by_name.get(posixpath.basename(path), [])
            found_paths = [("present_elsewhere", p) for p in moved] or [
                ("missing", "")
            ]

        for found, found_path in found_paths:
            problem = found not in expected_found[status]
            results.append((status, found, problem, path, found_path, reason))

    for status in expected_found:
        for found in ("present", "present_elsewhere", "missing"):
            count = sum(1 for r in results if r[0] == status and r[1] == found)
            if count:
                print(f"{count} {status} file(s) {found}")

    problems = [r for r in results if r[2]]
    print(f"{len(problems)} problem(s):")
    for status, found, _, path, found_path, _ in problems:
        print(f"  {status} file {found}: {path}")
        if found == "present_elsewhere":
            print(f"    found at {found_path}")

    with open(output_file, "w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(
            ["status", "found", "problem", "expected_path", "found_path", "reason"]
        )
        writer.writerows(results)

    print(f"Wrote {len(results)} row(s) to {output_file}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("review_file", nargs="?", default=default_review_file)
    parser.add_argument("-o", "--output", default=default_output_file)
    args = parser.parse_args()
    pipeline(args.review_file, args.output)
