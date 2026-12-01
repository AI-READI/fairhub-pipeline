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
from imaging_optomed_retinal_photography_root import Optomed


# Folder that holds the data for this script. Set it before running.
# Input is read from <DATA_ROOT>/optomed/input and output is written to
# <DATA_ROOT>/optomed/output (deleted and recreated on every run).
DATA_ROOT = "/path/to/data"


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
    Main function to parse command-line arguments and run the Optomed processing pipeline.
    """
    input_folder = os.path.join(DATA_ROOT, "optomed", "input")
    output_folder = os.path.join(DATA_ROOT, "optomed", "output")

    # delete the output_folder if it exists
    if os.path.exists(output_folder):
        shutil.rmtree(output_folder)

    os.makedirs(output_folder)

    print("--- Starting Optomed Processing Pipeline ---")
    print(f"Input Folder: {input_folder}")
    print(f"Output Folder: {output_folder}")
    print("-----------------------------------------")

    # 2. --- Setup ---
    # Initialize your custom class
    optomed_instance = Optomed()

    # Define paths for each step within the main output folder
    step2_folder = os.path.join(output_folder, "step2_organized")
    step3_folder = os.path.join(output_folder, "step3_converted_dicom")
    step4_folder = os.path.join(output_folder, "step4_final_structure")
    metadata_folder = os.path.join(output_folder, "metadata")
    logs_folder = os.path.join(output_folder, "logs")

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
    folders = imaging_utils.list_subfolders(input_folder)
    for folder in tqdm(folders, desc="Organizing Folders"):

        filtered_list = imaging_utils.get_filtered_file_names(folder)

        for file in tqdm(filtered_list, desc="Organizing Files"):

            try:
                organize_result = optomed_instance.organize(file, step2_folder)

            except Exception as e:
                # If an error occurs, log it and continue to the next folder
                print(f"\nERROR organizing {file}: {e}")
                write_log(step2_log_path, file, "FAILURE", str(e))

    # Step 2: Convert to DICOM
    print("\nStep: Converting to DICOM format...")
    step3_log_path = os.path.join(logs_folder, "step3_convert_log.csv")
    folders = imaging_utils.list_subfolders(step2_folder)
    protocols = ["optomed_mac_or_disk_centered_cfp"]

    for protocol in protocols:
        output = os.path.join(step3_folder, protocol)
        if not os.path.exists(output):
            os.makedirs(output)

        files = imaging_utils.get_filtered_file_names(
            os.path.join(step2_folder, protocol)
        )

        for file in tqdm(files, desc="Converting"):
            try:
                convert_result = optomed_instance.convert(file, output)

            except Exception as e:
                # If an error occurs, log it and continue to the next folder
                print(f"\nERROR converting {file}: {e}")
                write_log(step3_log_path, file, "FAILURE", str(e))

    # Step 3: Final Structure and Metadata Extraction
    print("\nStep: Arranging final structure and extracting metadata...")
    step4_log_path = os.path.join(logs_folder, "step4_final_log.csv")
    folders = imaging_utils.list_subfolders(step3_folder)

    for folder in folders:
        filelist = imaging_utils.get_filtered_file_names(folder)

        for file in tqdm(filelist):
            try:
                full_file_path = imaging_utils.format_file(file, step4_folder)
                if full_file_path:
                    metadata_result = optomed_instance.metadata(
                        full_file_path, metadata_folder
                    )

            except Exception as e:
                # If an error occurs, log it and continue to the next folder
                print(f"\nERROR finalizing {file}: {e}")
                write_log(step4_log_path, file, "FAILURE", str(e))

    # filtered_list = imaging_utils.get_filtered_file_names(step3_folder)
    # for file in tqdm(filtered_list, desc="Converting (2/2)"):
    #     try:
    #         cov_result = optomed_instance.convert2(file, step4_folder)
    #         write_log(step3_2_log_path, file, "SUCCESS")

    #     except Exception as e:
    #         # If an error occurs, log it and continue to the next folder
    #         print(f"\nERROR converting {file}: {e}")
    #         write_log(step3_2_log_path, file, "FAILURE", str(e))

    # # Step 4: Final Structure and Metadata Extraction
    # print("\nStep: Arranging final structure and extracting metadata...")
    # step4_log_path = os.path.join(logs_folder, "step4_final_log.csv")
    # filelist = imaging_utils.get_filtered_file_names(step4_folder)
    # for file in tqdm(filelist, desc="Finalizing"):
    #     try:
    #         if "optomed" in file:
    #             full_file_path = imaging_utils.format_file(file, step5_folder)

    #             if full_file_path:
    #                 metadata_result = optomed_instance.metadata(
    #                     full_file_path, metadata_folder
    #                 )
    #                 write_log(step4_log_path, file, "SUCCESS")

    #     except Exception as e:
    #         # If an error occurs, log it and continue to the next folder
    #         print(f"\nERROR finalizing {file}: {e}")
    #         write_log(step4_log_path, file, "FAILURE", str(e))

    # print("\n--- Pipeline Finished ---")


if __name__ == "__main__":
    # This block ensures that the main() function is called only when
    # the script is executed directly from the terminal.
    main()
