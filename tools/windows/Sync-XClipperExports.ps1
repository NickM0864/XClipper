# Moves completed XClipper incremental exports into the shared folder C:\x_event_log.
#
# Chrome writes "name.json.crdownload" while a download runs and renames it to
# "name.json" only when it completes, so this script only picks up *.json files.
# Each file is copied into a staging folder on the same volume, then renamed into
# the share. A rename on one volume is atomic, so a consumer never sees a partial
# file. A file already present in the share is never overwritten (exports are
# immutable), and the Downloads copy is deleted only after its size matches.
#
# Run with Windows PowerShell 5.1 or PowerShell 7. See docs/INCREMENTAL.md, section
# "Windows delivery", for the Task Scheduler entry.

param(
    [string]$Source = (Join-Path $env:USERPROFILE 'Downloads\xclipper-incremental'),
    [string]$Destination = 'C:\x_event_log',
    [string]$Staging = 'C:\ProgramData\xclipper\staging',
    [string]$LogFile = (Join-Path $env:LOCALAPPDATA 'xclipper\sync.log')
)

$ErrorActionPreference = 'Stop'

function Write-Log([string]$Message) {
    $line = '{0} {1}' -f (Get-Date -Format 's'), $Message
    New-Item -ItemType Directory -Force -Path (Split-Path -Parent $LogFile) | Out-Null
    Add-Content -LiteralPath $LogFile -Value $line
}

# Atomic rename needs the staging folder and the share on the same volume.
$stagingRoot = [System.IO.Path]::GetPathRoot((New-Item -ItemType Directory -Force -Path $Staging).FullName)
$destRoot = [System.IO.Path]::GetPathRoot((New-Item -ItemType Directory -Force -Path $Destination).FullName)
if ($stagingRoot -ne $destRoot) {
    Write-Log "ABORT staging ($stagingRoot) and destination ($destRoot) are on different volumes"
    exit 2
}

if (-not (Test-Path -LiteralPath $Source)) {
    Write-Log "nothing to do: $Source does not exist yet"
    exit 0
}

$moved = 0
$skipped = 0
foreach ($file in Get-ChildItem -LiteralPath $Source -Filter '*.json' -File) {
    $target = Join-Path $Destination $file.Name
    if (Test-Path -LiteralPath $target) {
        # Already delivered on an earlier pass. Drop the Downloads copy only if it matches.
        if ((Get-Item -LiteralPath $target).Length -eq $file.Length) {
            Remove-Item -LiteralPath $file.FullName
        }
        $skipped++
        continue
    }

    $stage = Join-Path $Staging ($file.Name + '.part')
    Copy-Item -LiteralPath $file.FullName -Destination $stage -Force
    if ((Get-Item -LiteralPath $stage).Length -ne $file.Length) {
        Remove-Item -LiteralPath $stage -ErrorAction SilentlyContinue
        Write-Log "size mismatch copying $($file.Name); will retry on the next pass"
        continue
    }
    Move-Item -LiteralPath $stage -Destination $target   # rename on one volume: atomic
    Remove-Item -LiteralPath $file.FullName
    $moved++
}

Write-Log "done: moved=$moved already-present=$skipped"
