# Local development run (Windows, VS Code PowerShell terminal).
# Reads data/regularite_tgv.csv, writes Parquet to output/. Not used as evidence.
# Usage: powershell -ExecutionPolicy Bypass -File src\scripts\run_local.ps1
$ErrorActionPreference = "Stop"
$Root = (Resolve-Path "$PSScriptRoot\..\..").Path
$Fwd = $Root -replace '\\', '/'

$env:TGV_RAW_PATH = "$Fwd/data/regularite_tgv.csv"
$env:TGV_OUT_PREFIX = "$Fwd/output"
$env:TGV_DUCKDB_PATH = "$Fwd/output/tgv.duckdb"

if (-not (Test-Path "$Root\data\regularite_tgv.csv")) { & "$Root\src\ingest\download.ps1" }
foreach ($d in "silver", "gold", "quarantine", "quality") {
    New-Item -ItemType Directory -Force "$Root\output\$d" | Out-Null
}

uv run python "$Root\src\scripts\run_dbt.py" build --project-dir "$Root\src\dbt_tgv" --profiles-dir "$Root\src\dbt_tgv" --target local
uv run python "$Root\src\verify\verify_gold.py" --raw $env:TGV_RAW_PATH --gold "$env:TGV_OUT_PREFIX/gold/route_punctuality.parquet"
