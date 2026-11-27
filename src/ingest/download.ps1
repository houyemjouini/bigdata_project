# Windows version of download.sh (local development only).
# Usage: powershell -File src\ingest\download.ps1
$ErrorActionPreference = "Stop"
$SourceUrl = "https://ressources.data.sncf.com/api/explore/v2.1/catalog/datasets/regularite-mensuelle-tgv-aqst/exports/csv?use_labels=true"
$Root = Resolve-Path "$PSScriptRoot\..\.."
$Out = Join-Path $Root "data\regularite_tgv.csv"

New-Item -ItemType Directory -Force (Join-Path $Root "data") | Out-Null
Invoke-WebRequest -Uri $SourceUrl -OutFile $Out

$Size = (Get-Item $Out).Length
"downloaded_at_utc : " + (Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ")
"size_bytes        : $Size"
"sha256            : " + (Get-FileHash $Out -Algorithm SHA256).Hash.ToLower()
if ($Size -lt 1000000 -or $Size -gt 5000000) { throw "raw data must be between 1 MB and 5 MB" }
