"""Process spectralis data files locally with two DICOM converters, writing each to its own output tree."""

import os
import shutil
import subprocess
from traceback import format_exc

# Spectralis DICOM converter executables to run.
# Each one writes to its own tree: <output_folder>/<label>/<subfolder>/converted
dicom_executables = {
    "converter-a": os.path.abspath(
        "C:\\Users\\b2aiUsr\\Downloads\\spx-dicom-converter-2\\1.0.2.0\\SP-X_DICOM_Converter.exe"
    ),
    "converter-b": os.path.abspath(
        "C:\\Users\\b2aiUsr\\Downloads\\spx-dicom-converter\\spx-dicom-converter\\SP-X_DICOM_Converter.exe"
    ),
}

# Input folder: subfolders to process (one per subject/session)
# Output folder: where converted output is written (one subfolder per input subfolder)
input_folder = os.path.abspath("G:\\spectralis\\raw-data")
output_folder = os.path.abspath("G:\\spectralis\\preprocessed")


def main():
    """Process all subfolders in input_folder with each DICOM converter; write output to output_folder/<label>."""

    if not os.path.isdir(input_folder):
        raise SystemExit(f"Input folder does not exist: {input_folder}")

    os.makedirs(output_folder, exist_ok=True)

    subfolders = [
        name
        for name in os.listdir(input_folder)
        if os.path.isdir(os.path.join(input_folder, name))
    ]

    if not subfolders:
        print(f"No subfolders found in {input_folder}")
        return

    for label, executable in dicom_executables.items():
        if not os.path.isfile(executable):
            raise SystemExit(f"Executable for {label} does not exist: {executable}")

    for label, executable in dicom_executables.items():
        executable_output_folder = os.path.join(output_folder, label)
        os.makedirs(executable_output_folder, exist_ok=True)

        for folder_name in subfolders:
            print(f"[{label}] Processing folder {folder_name}")

            source_dir = os.path.join(input_folder, folder_name)
            temp_output_dir = None

            try:
                temp_output_dir = os.path.join(executable_output_folder, folder_name)
                os.makedirs(temp_output_dir, exist_ok=True)
                output_dir = os.path.join(temp_output_dir, "converted")

                print(f"[{label}] Running executable for folder {folder_name}")
                command = [executable, source_dir, output_dir]
                result = subprocess.run(
                    command,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                    errors="replace",
                )
                if result.stdout:
                    print(result.stdout)
                if result.stderr:
                    print(result.stderr)
                if result.returncode != 0:
                    raise RuntimeError(
                        f"{executable} exited with code {result.returncode}\n"
                        f"Command: {subprocess.list2cmdline(command)}\n"
                        f"--- stdout ---\n{result.stdout or '(empty)'}\n"
                        f"--- stderr ---\n{result.stderr or '(empty)'}"
                    )
            except Exception as e:
                print(f"[{label}] Command failed with error: {e}")
                error_log = format_exc()
                print(error_log)
                error_log_file = os.path.join(
                    executable_output_folder, f"{folder_name}_error_log.txt"
                )
                with open(error_log_file, "w") as f:
                    f.write(error_log)
                if temp_output_dir and os.path.isdir(temp_output_dir):
                    shutil.rmtree(temp_output_dir, ignore_errors=True)
                continue

            print(f"[{label}] Folder {folder_name} processed successfully")


if __name__ == "__main__":
    main()
