# Folder that holds the data. Set it before running. Forward slashes work on
# Windows too (for example "D:/data").
# Raw export folders are read from <DataRoot>/cirrus/raw and the converted output
# is written to <DataRoot>/cirrus/input (deleted and recreated on every run), which
# is the input of cirrus/process_cirrus.py.
$DataRoot = "/path/to/data"

# Zeiss Cirrus DICOM wrapper (proprietary, not included in this repository):
# the folder holding its bin/java.exe and wrapper jars, and the MATLAB Runtime
# javabuilder.jar it depends on
$ZeissToolDir = "/path/to/zeiss"
$ZeissWrapperDir = "$ZeissToolDir/cirrusDCMvisualizationsDICOMWrapper20240719_141654"
$MatlabJavaBuilderJar = "C:/Program Files/MATLAB/MATLAB Runtime/v91/toolbox/javabuilder/jar/javabuilder.jar"

$baseFolders = @(
    (Join-Path (Join-Path $DataRoot "cirrus") "raw")
)
$outputRoot = Join-Path (Join-Path $DataRoot "cirrus") "input"

# Delete the output folder if it exists
if (Test-Path $outputRoot) {
    Remove-Item -Path $outputRoot -Recurse -Force
}

# Create the centralized output folder if it doesn't exist
if (-not (Test-Path $outputRoot)) {
    New-Item -ItemType Directory -Path $outputRoot | Out-Null
}

# Loop through each base folder
foreach ($baseFolder in $baseFolders) {
    # Loop through each subfolder in the current base folder
    Get-ChildItem -Directory $baseFolder | Where-Object { $_.Name -notmatch '_output' } | ForEach-Object {
        $subfolder = $_.FullName

        # Create a matching output folder inside the centralized output root
        $outputFolderName = "$($_.Name)_output"
        $outputFolder = Join-Path $outputRoot $outputFolderName

        # Ensure the output folder exists
        if (-not (Test-Path $outputFolder)) {
            New-Item -ItemType Directory -Path $outputFolder | Out-Null
        }

        # Run the Java command for each subfolder
        & "$ZeissToolDir/bin/java.exe" `
            -cp ".;$MatlabJavaBuilderJar;$ZeissWrapperDir/*" `
            demoVis "$subfolder" "$outputFolder" 0
    }
}