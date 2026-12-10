"""Run the normal local spectralis pipeline once per DICOM converter output.

preprocess_spectralis_and_pool_dual.py writes one tree per converter:
    <pre_root>/<label>/<subfolder>/converted
This script runs spectralis_pipeline_s_local.pipeline on each of those trees and writes
the final outputs to:
    <processed_root>/<label>/...
so compare_spectralis_dual_outputs.py can compare them.

The pipeline itself is imported unchanged, so both runs use exactly the same processing.
Azure writes (file map, status report, dependencies) go to a separate study folder per
label instead of the production AI-READI folders.
"""

import argparse
import os
import sys

from preprocess_spectralis_and_pool_dual import dicom_executables
from preprocess_spectralis_and_pool_dual import output_folder as preprocess_output_folder
import spectralis_pipeline_s_local
from spectralis_pipeline_s_local import pipeline

# The normal pipeline uses D:\temp; this machine only has G:. pipeline() and worker()
# read this module global at run time, so overriding it here is enough.
spectralis_pipeline_s_local.G_TEMP_DIR = "G:\\temp"

# Labels and input root come from the preprocess dual script so the two stay in step
labels = list(dicom_executables)

default_pre_root = preprocess_output_folder
default_processed_root = os.path.join(
    os.path.dirname(preprocess_output_folder), "processed"
)

# Azure folder for test-run metadata, kept apart from the production AI-READI folders.
# Note: the production ignore file is not read from here, so no folders are ignored.
azure_study_prefix = "AI-READI/test/spectralis-dual"


def main():
    parser = argparse.ArgumentParser(
        description="Run the local spectralis pipeline on each converter's output"
    )
    parser.add_argument("--workers", type=int, default=4, help="Number of workers")
    parser.add_argument(
        "--pre-root",
        type=str,
        default=default_pre_root,
        help="Folder holding one preprocessed tree per converter label",
    )
    parser.add_argument(
        "--processed-root",
        type=str,
        default=default_processed_root,
        help="Folder to write one processed tree per converter label",
    )
    parser.add_argument(
        "--labels",
        nargs="+",
        default=labels,
        help="Converter labels to process (default: all)",
    )
    args = parser.parse_args()

    input_folders = {
        label: os.path.join(args.pre_root, label) for label in args.labels
    }
    missing = [path for path in input_folders.values() if not os.path.isdir(path)]
    if missing:
        raise SystemExit(f"Input folders do not exist: {', '.join(missing)}")

    for label, input_folder in input_folders.items():
        output_folder = os.path.join(args.processed_root, label)

        print(f"[{label}] Using {args.workers} workers")
        print(f"[{label}] Input folder: {input_folder}")
        print(f"[{label}] Output folder: {output_folder}")

        pipeline(
            f"{azure_study_prefix}/{label}",
            args.workers,
            sys.argv,
            input_folder=input_folder,
            output_folder=output_folder,
        )

        print(f"[{label}] Finished")


if __name__ == "__main__":
    main()
