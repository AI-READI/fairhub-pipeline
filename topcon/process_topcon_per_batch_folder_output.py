import argparse
import csv
import os
import shutil
import sys
from datetime import datetime

from tqdm import tqdm

# This line is specific to your local machine's setup.
# It tells Python where to find your custom modules.
# Make the shared retinal imaging modules (retinal_common/) importable
retinal_common_path = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "retinal_common"
)
sys.path.append(retinal_common_path)
import imaging_utils

# Now that the path is added, you can import your custom modules
import pydicom
from imaging_maestro2_triton_root import Maestro2_Triton
from pydicom.datadict import DicomDictionary, keyword_dict
from pydicom.dataset import Dataset

# Folder that holds the data for this script. Set it before running.
# Input is read from <DATA_ROOT>/<mode>/input and output is written to
# <DATA_ROOT>/<mode>/output (deleted and recreated on every run), where
# <mode> is 'maestro2' or 'triton' (the -m argument).
DATA_ROOT = "/path/to/data"

# Define items as (VR, VM, description, is_retired flag, keyword)
#   Leave is_retired flag blank.
new_dict_items = {
    0x00221627: (
        "SQ",
        "1",
        "En Face Volume Descriptor Sequence",
        "",
        "EnFaceVolumeDescriptorSequence",
    ),
    0x00221629: (
        "CS",
        "1",
        "En Face Volume Descriptor Scope",
        "",
        "EnFaceVolumeDescriptorScope",
    ),
    0x0008114C: (
        "SQ",
        "1",
        "Referenced Segmentation Sequence",
        "",
        "ReferencedSegmentationSequence",
    ),
    0x00660005: ("FL", "1", "Surface Offset", "", "SurfaceOffset"),
}

# Update the dictionary itself
DicomDictionary.update(new_dict_items)

# Update the reverse mapping from name to tag
new_names_dict = dict([(val[4], tag) for tag, val in new_dict_items.items()])
keyword_dict.update(new_names_dict)


def write_log(log_file_path, input_path, status, error_message=""):
    """
    Appends a log entry to a specified CSV file.
    Creates the file and writes a header if it doesn't exist.

    Args:
        log_file_path (str): The full path to the log file.
        input_path (str): The input file or folder being processed.
        status (str): The result of the operation (e.g., "SUCCESS", "FAILURE").
        error_message (str, optional): The error message if the status is "FAILURE".
    """
    # Check if the log file needs a header
    file_exists = os.path.exists(log_file_path)

    # 'a' mode is for appending, newline='' prevents extra blank rows
    with open(log_file_path, "a", newline="") as csvfile:
        fieldnames = ["Timestamp", "Input", "Status", "ErrorMessage"]
        writer = csv.DictWriter(csvfile, fieldnames=fieldnames)

        if not file_exists:
            writer.writeheader()  # Write the header row

        writer.writerow(
            {
                "Timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "Input": input_path,
                "Status": status,
                "ErrorMessage": error_message,
            }
        )


def main():
    """
    Main function to parse command-line arguments and run the Topcon processing pipeline.
    """
    # 1. --- Argument Parsing ---
    parser = argparse.ArgumentParser(
        description="A script to process Topcon imaging data from raw files to structured DICOMs."
    )
    parser.add_argument(
        "-m",
        "--mode",
        dest="mode",
        required=True,
        help="Device to process: 'maestro2' or 'triton'.",
        metavar="MODE",
    )
    args = parser.parse_args()

    if args.mode not in ["triton", "maestro2"]:
        raise ValueError("Invalid mode. Valid options are 'triton' or 'maestro2'.")

    input_folder = os.path.join(DATA_ROOT, args.mode, "input")
    output_folder = os.path.join(DATA_ROOT, args.mode, "output")

    print("--- Starting Topcon Processing Pipeline ---")
    print(f"Input Folder: {input_folder}")
    print(f"Output Folder: {output_folder}")
    print("-----------------------------------------")

    # Delete the output folder if it exists
    if os.path.exists(output_folder):
        shutil.rmtree(output_folder)
        os.makedirs(output_folder)
    else:
        os.makedirs(output_folder)

    # 2. --- Setup ---
    # Initialize your custom class
    maestro2_triton_instance = Maestro2_Triton()

    # process each batch (input subfolder) into its own output folder
    batch_folders = imaging_utils.list_subfolders(input_folder)

    print(batch_folders)

    for batch_folder in tqdm(batch_folders, desc="Processing Batch Folders"):
        batch_name = os.path.basename(os.path.normpath(batch_folder))
        if batch_name.endswith("_output"):
            batch_name = batch_name[: -len("_output")]
        batch_name = batch_name.replace("Maestro2", "M2")
        batch_output = os.path.join(output_folder, batch_name)

        # Define paths for each step within the main output folder
        step2_folder = os.path.join(
            batch_output, "step2_organized"
        )  # batch_output instead of output_folder
        step3_folder = os.path.join(batch_output, "step3_converted_dicom")
        step4_folder = os.path.join(batch_output, "step4_final_structure")
        metadata_folder = os.path.join(batch_output, "metadata")
        logs_folder = os.path.join(batch_output, "logs")

        # Create the main output folder structure
        folders_to_recreate = [
            step2_folder,
            step3_folder,
            step4_folder,
            metadata_folder,
            logs_folder,
        ]

        print("Resetting output directories...")
        for folder in folders_to_recreate:
            # If the folder exists, delete it and all its contents
            if os.path.exists(folder):
                shutil.rmtree(folder)
            # Create the folder fresh
            os.makedirs(folder)

        print("Directory structure is ready.")

        # 3. --- Processing Pipeline ---

        # Step 1: Organize
        print("\nStep: Organizing files...")
        step2_log_path = os.path.join(logs_folder, "step2_organized_log.csv")

        subfolders = imaging_utils.list_subfolders(
            batch_folder
        )  # only this batch's subfolders (outer batch loop removed)
        print("BATCH:", batch_folder, "-> found folder count:", len(subfolders))
        for folder in tqdm(subfolders, desc="Organizing Folders"):

            try:
                organize_result = maestro2_triton_instance.organize(
                    folder, step2_folder
                )
                # write_log(step2_log_path, folder, "SUCCESS")

            except Exception as e:
                # If an error occurs, log it and continue to the next folder
                print(f"\nERROR organizing {folder}: {e}")
                write_log(step2_log_path, folder, "FAILURE", str(e))

        # Step 2: Convert to DICOM
        print("\nStep: Converting to DICOM format...")
        step3_log_path = os.path.join(logs_folder, "step3_convert_log.csv")
        folders = imaging_utils.list_subfolders(step2_folder)

        protocols = [
            "maestro2_3d_macula_oct",
            "maestro2_3d_wide_oct",
            "maestro2_mac_6x6_octa",
            "triton_3d_radial_oct",
            "triton_macula_6x6_octa",
            "triton_macula_12x12_octa",
        ]

        for protocol in protocols:
            output = os.path.join(step3_folder, protocol)
            if not os.path.exists(output):
                os.makedirs(output)

            folders = imaging_utils.list_subfolders(
                os.path.join(step2_folder, protocol)
            )

            if len(folders) == 0:
                continue

            for folder in tqdm(folders, desc="Converting"):
                print("CONVERTING:", folder)

                try:
                    convert_result = maestro2_triton_instance.convert(folder, output)
                    # write_log(step3_log_path, folder, "SUCCESS")
                except Exception as e:
                    # If an error occurs, log it and continue to the next folder
                    print(f"\nERROR converting {folder}: {e}")
                    write_log(step3_log_path, folder, "FAILURE", str(e))
                    print(e)

        # Step 3: Final Structure and Metadata Extraction
        print("\nStep: Arranging final structure and extracting metadata...")
        step4_log_path = os.path.join(logs_folder, "step4_final_log.csv")
        folders = imaging_utils.list_subfolders(step3_folder)

        for folder in folders:
            filelist = imaging_utils.get_filtered_file_names(folder)

            if len(filelist) == 0:
                continue

            for file in tqdm(filelist):
                try:
                    full_file_path = imaging_utils.format_file(file, step4_folder)
                    if full_file_path:
                        metadata_result = maestro2_triton_instance.metadata(
                            full_file_path, metadata_folder
                        )
                        # write_log(step4_log_path, file, "SUCCESS")

                except Exception as e:
                    # If an error occurs, log it and continue to the next folder
                    print(f"\nERROR finalizing {file}: {e}")
                    write_log(step4_log_path, file, "FAILURE", str(e))


if __name__ == "__main__":
    # This block ensures that the main() function is called only when
    # the script is executed directly from the terminal.
    main()
