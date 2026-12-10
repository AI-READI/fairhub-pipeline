"""Compare the final spectralis outputs of two DICOM converters.

Reads the trees written by spectralis_pipeline_s_local_dual.py:
    <processed_root>/<label_a>/...  and  <processed_root>/<label_b>/...

Output file names end in the SOP Instance UID, which can differ between converters, so
files are matched in this order:
  1. identical relative path;
  2. same folder and same name apart from the UID, plus the same acquisition tags
     (acquisition/content date-time, series and instance number, image size);
  3. same folder and name apart from the UID, when exactly one file is left on each side.
Anything still unmatched is listed as only in A or only in B.

Every matched pair is compared element by element (pixel data by hash) using
compare_dicom_outputs.compare_files. The report starts with a summary: file counts per
modality folder and how often each DICOM keyword differed, then the per-file detail.
"""

import argparse
import os
from collections import Counter, defaultdict

import pydicom

from compare_dicom_outputs import compare_files
from preprocess_spectralis_and_pool_dual import dicom_executables
from preprocess_spectralis_and_pool_dual import output_folder as preprocess_output_folder

# Same defaults as spectralis_pipeline_s_local_dual.py (not imported from there so this
# script does not need the pipeline's Azure dependencies)
default_processed_root = os.path.join(
    os.path.dirname(preprocess_output_folder), "processed"
)
default_label_a, default_label_b = list(dicom_executables)[:2]

# Tags that should describe the same acquisition no matter which converter wrote the file
MATCH_KEYWORDS = [
    "AcquisitionDateTime",
    "AcquisitionDate",
    "AcquisitionTime",
    "ContentDate",
    "ContentTime",
    "SeriesNumber",
    "InstanceNumber",
    "Rows",
    "Columns",
    "NumberOfFrames",
]


def collect_files(folder):
    """Return {relative path: absolute path} for every .dcm file under folder."""
    files = {}
    for root, _dirs, names in os.walk(folder):
        for name in names:
            if name.lower().endswith(".dcm"):
                path = os.path.join(root, name)
                files[os.path.relpath(path, folder)] = path
    return files


def group_key(rel_path):
    """Folder plus file name without the trailing _<SOPInstanceUID>.dcm."""
    folder, name = os.path.split(rel_path)
    stem = os.path.splitext(name)[0]
    return folder, stem.rsplit("_", 1)[0]


def content_key(path):
    """Tag values that identify the acquisition, independent of generated UIDs."""
    ds = pydicom.dcmread(path, stop_before_pixels=True, force=True)
    return tuple(str(ds.get(keyword, "")) for keyword in MATCH_KEYWORDS)


def modality_folder(rel_path):
    """First three folder levels, e.g. retinal_octa/enface/heidelberg_spectralis."""
    parts = rel_path.split(os.sep)
    return os.sep.join(parts[:3]) if len(parts) > 3 else os.path.dirname(rel_path)


def match_files(files_a, files_b):
    """Return (pairs, only_a, only_b, notes). pairs is a list of (rel_a, rel_b, how)."""
    pairs = []
    notes = []

    common = set(files_a) & set(files_b)
    pairs.extend((rel, rel, "same path") for rel in sorted(common))

    groups_a = defaultdict(list)
    groups_b = defaultdict(list)
    for rel in set(files_a) - common:
        groups_a[group_key(rel)].append(rel)
    for rel in set(files_b) - common:
        groups_b[group_key(rel)].append(rel)

    only_a, only_b = [], []

    for key in sorted(set(groups_a) | set(groups_b)):
        left = sorted(groups_a.get(key, []))
        right = sorted(groups_b.get(key, []))

        if left and right:
            keys_a, keys_b = {}, {}
            for rel in left:
                try:
                    keys_a[rel] = content_key(files_a[rel])
                except Exception as e:
                    notes.append(f"Could not read A/{rel} for matching ({e})")
            for rel in right:
                try:
                    keys_b[rel] = content_key(files_b[rel])
                except Exception as e:
                    notes.append(f"Could not read B/{rel} for matching ({e})")

            by_key_b = defaultdict(list)
            for rel, k in keys_b.items():
                by_key_b[k].append(rel)

            unmatched_left = []
            for rel in left:
                k = keys_a.get(rel)
                if k is not None and by_key_b.get(k):
                    other = by_key_b[k].pop(0)
                    right.remove(other)
                    pairs.append((rel, other, "same acquisition tags"))
                else:
                    unmatched_left.append(rel)
            left = unmatched_left

            if len(left) == 1 and len(right) == 1:
                pairs.append((left[0], right[0], "only candidate in group"))
                left, right = [], []

        only_a.extend(left)
        only_b.extend(right)

    return pairs, sorted(only_a), sorted(only_b), notes


def main():
    parser = argparse.ArgumentParser(
        description="Compare final spectralis outputs from two DICOM converters"
    )
    parser.add_argument("--processed-root", default=default_processed_root)
    parser.add_argument("--label-a", default=default_label_a)
    parser.add_argument("--label-b", default=default_label_b)
    parser.add_argument(
        "--report",
        default=None,
        help="Report path (default: <processed-root>/<label-a>_vs_<label-b>.txt)",
    )
    args = parser.parse_args()

    folder_a = os.path.join(args.processed_root, args.label_a)
    folder_b = os.path.join(args.processed_root, args.label_b)
    report_file = args.report or os.path.join(
        args.processed_root, f"{args.label_a}_vs_{args.label_b}.txt"
    )

    for folder in (folder_a, folder_b):
        if not os.path.isdir(folder):
            raise SystemExit(f"Folder does not exist: {folder}")

    files_a, files_b = collect_files(folder_a), collect_files(folder_b)
    pairs, only_a, only_b, notes = match_files(files_a, files_b)

    counts_a = Counter(modality_folder(rel) for rel in files_a)
    counts_b = Counter(modality_folder(rel) for rel in files_b)

    keyword_diff_counts = Counter()
    match_methods = Counter(how for _a, _b, how in pairs)
    detail = []
    identical = 0
    differing = 0
    unreadable = 0

    for rel_a, rel_b, how in pairs:
        title = rel_a if rel_a == rel_b else f"{rel_a}\n  <-> {rel_b} ({how})"
        try:
            diffs = compare_files(files_a[rel_a], files_b[rel_b])
        except Exception as e:
            unreadable += 1
            detail.append(f"{title}: could not read as DICOM ({e})")
            continue
        if diffs:
            differing += 1
            detail.append(f"{title}: {len(diffs)} differing elements")
            detail.extend(diffs)
            for line in diffs:
                # "  only in A: <tag> <keyword> = ..." or "  <tag> <keyword>:"
                text = line.strip()
                for prefix in ("only in A: ", "only in B: "):
                    if text.startswith(prefix):
                        text = text[len(prefix):]
                parts = text.split()
                if len(parts) >= 2:
                    keyword_diff_counts[parts[1].rstrip(":") or parts[0]] += 1
        else:
            identical += 1

    lines = [
        f"A: {folder_a} ({len(files_a)} files)",
        f"B: {folder_b} ({len(files_b)} files)",
        "",
        "Files per modality folder (A / B):",
    ]
    for folder in sorted(set(counts_a) | set(counts_b)):
        marker = "" if counts_a[folder] == counts_b[folder] else "  <-- differs"
        lines.append(f"  {folder}: {counts_a[folder]} / {counts_b[folder]}{marker}")

    lines += [
        "",
        f"Matched pairs:                    {len(pairs)}",
    ]
    lines += [f"  by {how}: {n}" for how, n in sorted(match_methods.items())]
    lines += [
        f"Matched with identical elements:  {identical}",
        f"Matched with differences:         {differing}",
        f"Matched but unreadable:           {unreadable}",
        f"Only in A:                        {len(only_a)}",
        f"Only in B:                        {len(only_b)}",
        "",
        "Elements that differed (number of file pairs):",
    ]
    if keyword_diff_counts:
        lines += [f"  {kw}: {n}" for kw, n in keyword_diff_counts.most_common()]
    else:
        lines.append("  (none)")

    summary_end = len(lines)

    if notes:
        lines += ["", "Notes:"] + [f"  {n}" for n in notes]
    if only_a:
        lines += ["", "Only in A:"] + [f"  {rel}" for rel in only_a]
    if only_b:
        lines += ["", "Only in B:"] + [f"  {rel}" for rel in only_b]
    if detail:
        lines += ["", "Differences per file:"] + detail

    os.makedirs(os.path.dirname(os.path.abspath(report_file)), exist_ok=True)
    with open(report_file, "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")

    print("\n".join(lines[:summary_end]))
    print(f"\nReport written to {report_file}")


if __name__ == "__main__":
    main()
