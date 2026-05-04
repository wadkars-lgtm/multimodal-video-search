# create_venv.ps1
# Creates .venv in the repo root, upgrades pip, and installs the project
# in editable mode with dev + worker + UI extras.
#
# Run from the repo root:
#   powershell -ExecutionPolicy Bypass -File scripts\create_venv.ps1

param(
    [string]$Extras = "workers,ui,dataset,dev"
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$RepoRoot = Split-Path -Parent $PSScriptRoot
$VenvDir  = Join-Path $RepoRoot ".venv"
$Python   = "python"

# ---------------------------------------------------------------------------
# 1. Verify Python 3.11+
# ---------------------------------------------------------------------------
Write-Host ""
Write-Host "Checking Python version..." -ForegroundColor Cyan
$VersionOutput = & $Python --version 2>&1
if ($LASTEXITCODE -ne 0) {
    Write-Error "python not found on PATH. Install Python 3.11+ and try again."
    exit 1
}

$VersionString = ($VersionOutput -replace "Python ", "").Trim()
$Parts = $VersionString.Split(".")
$Major = [int]$Parts[0]
$Minor = [int]$Parts[1]

if ($Major -lt 3 -or ($Major -eq 3 -and $Minor -lt 11)) {
    Write-Error "Python 3.11+ required. Found: $VersionString"
    exit 1
}
Write-Host "  Found Python $VersionString" -ForegroundColor Green

# ---------------------------------------------------------------------------
# 2. Create virtual environment
# ---------------------------------------------------------------------------
if (Test-Path $VenvDir) {
    Write-Host ""
    Write-Host ".venv already exists at $VenvDir" -ForegroundColor Yellow
    $Confirm = Read-Host "Recreate it? [y/N]"
    if ($Confirm -notmatch "^[Yy]$") {
        Write-Host "Skipping venv creation." -ForegroundColor Yellow
    } else {
        Write-Host "Removing existing .venv..." -ForegroundColor Cyan
        Remove-Item -Recurse -Force $VenvDir
        Write-Host "Creating fresh .venv..." -ForegroundColor Cyan
        & $Python -m venv $VenvDir
    }
} else {
    Write-Host ""
    Write-Host "Creating .venv at $VenvDir..." -ForegroundColor Cyan
    & $Python -m venv $VenvDir
}

# ---------------------------------------------------------------------------
# 3. Locate pip inside the new venv
# ---------------------------------------------------------------------------
$VenvPip    = Join-Path $VenvDir "Scripts\pip.exe"
$VenvPython = Join-Path $VenvDir "Scripts\python.exe"

# ---------------------------------------------------------------------------
# 4. Upgrade pip
# ---------------------------------------------------------------------------
Write-Host ""
Write-Host "Upgrading pip..." -ForegroundColor Cyan
& $VenvPython -m pip install --upgrade pip

# ---------------------------------------------------------------------------
# 5. Install project in editable mode with requested extras
# ---------------------------------------------------------------------------
Write-Host ""
Write-Host "Installing multimodal-video-search[$Extras] (editable)..." -ForegroundColor Cyan
& $VenvPip install -e "$RepoRoot[$Extras]"

# ---------------------------------------------------------------------------
# 6. Print PyTorch install reminder
# ---------------------------------------------------------------------------
Write-Host ""
Write-Host "---------------------------------------------------------------" -ForegroundColor DarkGray
Write-Host " PyTorch is NOT installed yet." -ForegroundColor Yellow
Write-Host " For RTX 5090 (CUDA 12.8) run:" -ForegroundColor Yellow
Write-Host ""
Write-Host "   .venv\Scripts\pip install torch torchvision ``" -ForegroundColor White
Write-Host "       --index-url https://download.pytorch.org/whl/cu128" -ForegroundColor White
Write-Host ""
Write-Host " Then validate GPU access:" -ForegroundColor Yellow
Write-Host ""
Write-Host "   .venv\Scripts\python -c ""import torch; print(torch.cuda.get_device_name(0))""" -ForegroundColor White
Write-Host "---------------------------------------------------------------" -ForegroundColor DarkGray
Write-Host ""
Write-Host "Done. Activate the venv with:" -ForegroundColor Green
Write-Host "  .venv\Scripts\Activate.ps1" -ForegroundColor White
Write-Host ""
