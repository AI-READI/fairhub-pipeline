"""Scan local dataset folders for anything that looks like a birthdate / DOB.

Every file (except WFDB .dat signal files, which are pure binary) is read in
chunks and searched for:
- keywords: birth, birthdate, date_of_birth, dob, d.o.b, born, bday, ...
- dates whose year falls in a "birth year" range (default 1900-2015). The
  study itself ran 2023-2026, so normal data timestamps are not flagged.
  Formats: YYYY-MM-DD, YYYY/MM/DD, YYYY.MM.DD, MM/DD/YYYY, MM-DD-YYYY,
  DD.MM.YYYY and compact YYYYMMDD.
- age-looking values whose age falls in an "age" range (default 90-96, where
  most participants are): "age: 92", "aged 92", "Age (years)=92",
  "92 years old", "92 yo", DICOM-style "092Y".
- file and folder names containing a keyword or an age-like token.

Headers are also parsed and every field name is checked against variations of
age / DOB / birthdate (camelCase, snake_case, prefixes like patient_ / subject_,
suffixes like _years / _at_visit / _group, yob, year_of_birth, ...):
- "# key: value" comment lines (env CSV metadata, WFDB .hea comments)
- the names listed in a "data_column_list" header
- the column header row of CSV / TSV / TXT files
Field names are matched on whole tokens, so "usage", "page", "voltage" etc.
are not mistaken for "age".

Files are scanned in parallel by a pool of worker processes (one per CPU by
default). Concerns are printed as each file finishes (via tqdm.write so the
progress bar stays intact) and every hit is also saved to a CSV.

Usage:
    python check_birthdates.py
    python check_birthdates.py /path/a /path/b --min-year 1900 --max-year 2015
    python check_birthdates.py --min-age 90 --max-age 96
    python check_birthdates.py --workers 16
"""

import argparse
import csv
import os
import re
from multiprocessing import Pool

from tqdm import tqdm

default_folders = [
    "/Users/sanjay/Downloads/environment",
    "/Users/sanjay/Downloads/cardiac_ecg",
]
default_output_file = "birthdate_check.csv"
# WFDB .dat files are raw binary signal samples with no text metadata
skip_extensions = {".dat"}

chunk_size = 16 * 1024 * 1024  # 16 MB per worker
# Keep this many bytes from the end of a chunk so a match that straddles two
# chunks is still found
overlap = 256
context_chars = 60
# Per-file cap on printed hits (all hits still go to the CSV)
max_printed_per_file = 5

keyword_pattern = (
    rb"birth|b[\-_ ]?day|date[\-_ ]?of[\-_ ]?birth|(?<![a-z])d\.?o\.?b(?![a-z])"
    rb"|(?<![a-z])born(?![a-z])"
)
keyword_re = re.compile(keyword_pattern, re.IGNORECASE)

# Phrases that look like someone's age appearing in the content
age_value_pattern = (
    # age: 54, aged 54, Age (years) = 54, age_yrs 54
    rb"(?<![a-z])aged?[\-_ ]?(?:\(?\s*(?:y|yrs?|years?)\s*\)?)?\s*[:=]?\s*\d{1,3}(?![\d.])"
    # 54 years old, 54-year-old, 54 yrs old, 54 yo, 54 y/o, 54 years of age
    rb"|(?<![\w.])\d{1,3}\s*[\-_ ]?\s*(?:y/?o|yrs?[\-_ ]*old|years?[\-_ ]*old"
    rb"|years?[\-_ ]*of[\-_ ]*age)(?![a-z])"
    # DICOM PatientAge style: 054Y
    rb"|(?<![\w.])0\d{2}Y(?![\w])"
)
age_value_re = re.compile(age_value_pattern, re.IGNORECASE)

# Header / column field-name matching (applied to normalised names)
name_prefixes = (
    r"(?:patient|pt|subject|subj|participant|person|meta|current|visit|baseline"
    r"|enrollment|enrolment|screening|consent|exam|scan|study)?"
)
dob_name_re = re.compile(
    r"birth|bday|dateofbirth|^" + name_prefixes + r"(?:dob|yob|born)$"
)
dob_tokens = {"dob", "yob", "born", "bday", "birthday", "birthdate", "natal"}
age_name_re = re.compile(
    r"^" + name_prefixes + r"ages?"
    r"(?:d|y|yr|yrs|years?|inyears|inyrs|months?|yearsold|"
    r"at(?:visit|scan|exam|enrol+ment|consent|screening|baseline|study|test|diagnosis|dx)"
    r"|group|grp|range|bin|band|bracket|category|cat|decade|class)?$"
)
age_tokens = {"age", "ages", "aged", "yrs", "yearsold", "yo"}
header_extensions = {".csv", ".tsv", ".txt"}
# Only look at the start of a file for headers
header_scan_bytes = 1024 * 1024

# Set in each worker by init_worker
date_re = None
min_age = 90
max_age = 96


def build_date_re(min_year, max_year):
    years = "|".join(str(y) for y in range(max_year, min_year - 1, -1))
    y = rb"(?P<y%d>" + years.encode() + rb")"
    mm = rb"(?:0?[1-9]|1[0-2])"
    dd = rb"(?:0?[1-9]|[12]\d|3[01])"
    mm2 = rb"(?:0[1-9]|1[0-2])"
    dd2 = rb"(?:0[1-9]|[12]\d|3[01])"
    sep = rb"[-/.]"
    start = rb"(?<![\w.])"
    end = rb"(?![\w])"
    patterns = [
        # YYYY-MM-DD (also / and .)
        start + (y % 1) + sep + mm + sep + dd + end,
        # MM/DD/YYYY, MM-DD-YYYY, DD.MM.YYYY (day/month order ambiguous)
        start + rb"\d{1,2}" + sep + rb"\d{1,2}" + sep + (y % 2) + end,
        # compact YYYYMMDD
        start + (y % 3) + mm2 + dd2 + rb"(?![\w.])",
    ]
    return re.compile(b"|".join(rb"(?:" + p + rb")" for p in patterns))


def init_worker(min_year, max_year, age_min, age_max):
    global date_re, min_age, max_age
    date_re = build_date_re(min_year, max_year)
    min_age, max_age = age_min, age_max


def age_in_range(match):
    """True if the number in an age_value match is within the age range."""
    num = re.search(rb"\d{1,3}", match)
    return num is not None and min_age <= int(num.group(0)) <= max_age


def get_context(data, start, end):
    lo = max(0, start - context_chars)
    hi = min(len(data), end + context_chars)
    # Stay on the matched line
    nl = data.rfind(b"\n", lo, start)
    if nl != -1:
        lo = nl + 1
    nl = data.find(b"\n", end, hi)
    if nl != -1:
        hi = nl
    text = data[lo:hi].decode("utf-8", errors="replace")
    return "".join(c if c.isprintable() else "." for c in text).strip()


def name_tokens(name):
    name = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", name)
    return [t for t in re.split(r"[^a-z0-9]+", name.lower()) if t]


def classify_field(name):
    """Return "header_dob", "header_age" or None for a field / column name."""
    tokens = name_tokens(name)
    if not tokens:
        return None
    compact = "".join(tokens)
    if dob_name_re.search(compact) or dob_tokens.intersection(tokens):
        return "header_dob"
    if (
        age_name_re.search(compact)
        or age_tokens.intersection(tokens)
        or any(age_name_re.search(t) for t in tokens)
        or ("years" in tokens and "old" in tokens)
    ):
        return "header_age"
    return None


def check_headers(path, data):
    """Check header field names in the first chunk of a file.

    Returns hits in the same shape as scan_file.
    """
    hits = []
    ext = os.path.splitext(path)[1].lower()
    is_hea = ext == ".hea"
    offset = 0
    lines = data[:header_scan_bytes].split(b"\n")
    # The last piece may be a partial line
    if len(data) > header_scan_bytes:
        lines = lines[:-1]

    def add(name, line_no, line_offset, line_text):
        kind = classify_field(name)
        if kind:
            hits.append((kind, name, line_no, line_offset, line_text))

    for line_no, raw in enumerate(lines, start=1):
        line_offset = offset
        offset += len(raw) + 1
        text = raw.decode("utf-8", errors="replace").strip()
        clean = "".join(c if c.isprintable() else "." for c in text)
        if not text:
            continue
        if text.startswith("#"):
            body = text.lstrip("#").strip()
            if ":" in body:
                key, value = body.split(":", 1)
            elif "=" in body:
                key, value = body.split("=", 1)
            else:
                continue
            add(key.strip(), line_no, line_offset, clean)
            if key.strip().lower() == "data_column_list":
                for col in re.split(r"[,\t]", value):
                    if col.strip():
                        add(col.strip(), line_no, line_offset, clean)
            continue
        if is_hea:
            # Record / signal lines; comments can follow them
            continue
        if ext in header_extensions:
            delim = "\t" if "\t" in text else ","
            for col in text.split(delim):
                col = col.strip().strip('"').strip("'")
                if col:
                    add(col, line_no, line_offset, clean[:200])
        # First non-comment line ends the header block
        break
    return hits


def scan_file(path):
    """Worker: return (path, bytes_read, hits, error).

    Each hit is (kind, match, line_number, byte_offset, context).
    """
    hits = []
    bytes_read = 0
    line_offset = 0  # newlines seen before the start of `buffer`
    byte_offset = 0  # absolute offset of the start of `buffer`
    tail = b""
    seen = set()
    first = True

    try:
        with open(path, "rb") as f:
            while True:
                chunk = f.read(chunk_size)
                if not chunk:
                    break
                bytes_read += len(chunk)
                buffer = tail + chunk
                if first:
                    hits.extend(check_headers(path, buffer))
                    first = False

                for kind, regex in (
                    ("keyword", keyword_re),
                    ("date", date_re),
                    ("age_value", age_value_re),
                ):
                    for m in regex.finditer(buffer):
                        abs_start = byte_offset + m.start()
                        if (kind, abs_start) in seen:
                            continue  # already found in the overlap region
                        if kind == "age_value" and not age_in_range(m.group(0)):
                            continue
                        seen.add((kind, abs_start))
                        line_no = line_offset + buffer.count(b"\n", 0, m.start()) + 1
                        hits.append(
                            (
                                kind,
                                m.group(0).decode("utf-8", errors="replace"),
                                line_no,
                                abs_start,
                                get_context(buffer, m.start(), m.end()),
                            )
                        )

                # Keep only the overlap seen-set entries to bound memory
                keep_from = byte_offset + len(buffer) - overlap
                seen = {s for s in seen if s[1] >= keep_from}

                tail = buffer[-overlap:]
                consumed = len(buffer) - len(tail)
                line_offset += buffer.count(b"\n", 0, consumed)
                byte_offset += consumed
    except OSError as e:
        return path, bytes_read, hits, str(e)

    return path, bytes_read, hits, None


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("folders", nargs="*", default=default_folders)
    parser.add_argument("--min-year", type=int, default=1900)
    parser.add_argument(
        "--max-year",
        type=int,
        default=2015,
        help="latest year treated as a possible birth year (default 2015)",
    )
    parser.add_argument(
        "--min-age",
        type=int,
        default=90,
        help="youngest age flagged in age-like values (default 90)",
    )
    parser.add_argument(
        "--max-age",
        type=int,
        default=96,
        help="oldest age flagged in age-like values (default 96)",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=os.cpu_count(),
        help="number of worker processes (default: CPU count)",
    )
    parser.add_argument("--output", default=default_output_file)
    args = parser.parse_args()

    files = []
    for folder in args.folders:
        if not os.path.isdir(folder):
            print(f"WARNING: folder not found, skipping: {folder}")
            continue
        for root, _dirs, names in os.walk(folder):
            for name in names:
                if name.startswith("."):
                    continue
                if os.path.splitext(name)[1].lower() in skip_extensions:
                    continue
                files.append(os.path.join(root, name))
    sizes = {p: os.path.getsize(p) for p in files}
    # Largest first so a big file doesn't end up running alone at the end
    files.sort(key=lambda p: sizes[p], reverse=True)
    total_bytes = sum(sizes.values())
    print(f"Scanning {len(files)} files ({total_bytes / 1e9:.2f} GB)")
    print(f"Birth-year range: {args.min_year}-{args.max_year}")
    print(f"Age range: {args.min_age}-{args.max_age}")
    print(f"Workers: {args.workers}")

    counts = {
        "path": 0,
        "header_dob": 0,
        "header_age": 0,
        "keyword": 0,
        "age_value": 0,
        "date": 0,
    }
    files_with_hits = set()
    errors = 0

    with open(args.output, "w", newline="") as out_f, tqdm(
        total=total_bytes, unit="B", unit_scale=True, unit_divisor=1024
    ) as pbar:
        writer = csv.writer(out_f)
        writer.writerow(["file", "kind", "match", "line", "byte_offset", "context"])

        def report(path, hits):
            for i, (kind, match, line_no, offset, context) in enumerate(hits):
                counts[kind] += 1
                files_with_hits.add(path)
                writer.writerow([path, kind, match, line_no, offset, context])
                if i < max_printed_per_file:
                    tqdm.write(
                        f"[{kind.upper()}] {path}:{line_no}  "
                        f"match={match!r}  context={context!r}"
                    )
                elif i == max_printed_per_file:
                    tqdm.write(
                        f"  ... {len(hits) - i} more hits in {path} "
                        f"(see {args.output})"
                    )
            if hits:
                out_f.flush()

        # File and folder names are cheap; check them up front
        for path in files:
            path_hits = [
                ("path", m.group(0).decode(), 0, 0, path)
                for m in keyword_re.finditer(path.encode())
            ]
            for part in path.split(os.sep):
                stem = os.path.splitext(part)[0]
                if classify_field(stem) == "header_age" or any(
                    classify_field(t) == "header_age" for t in name_tokens(stem)
                ):
                    path_hits.append(("path", part, 0, 0, path))
            report(path, path_hits)

        with Pool(
            args.workers,
            initializer=init_worker,
            initargs=(args.min_year, args.max_year, args.min_age, args.max_age),
        ) as pool:
            for path, _bytes_read, hits, error in pool.imap_unordered(
                scan_file, files, chunksize=1
            ):
                # Count the expected size so the bar always reaches 100%
                pbar.update(sizes[path])
                pbar.set_postfix_str(os.path.basename(path)[-40:], refresh=False)
                if error:
                    errors += 1
                    tqdm.write(f"[ERROR] {path}: {error}")
                report(path, hits)

    print()
    print(f"Total hits: {sum(counts.values())} in {len(files_with_hits)} files")
    for kind, n in counts.items():
        print(f"  {kind}: {n}")
    if errors:
        print(f"Files that could not be read: {errors}")
    print(f"Details written to {args.output}")


if __name__ == "__main__":
    main()
