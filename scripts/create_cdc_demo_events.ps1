$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
$python = Join-Path $root ".venv/Scripts/python.exe"
if (-not (Test-Path $python)) { throw "Python venv not found. Run: python -m venv .venv; pip install -r requirements.txt" }
& $python (Join-Path $root "src/generators/generate_cdc_events.py") --action demo
if ($LASTEXITCODE -ne 0) { throw "CDC event generation failed." }
