#!/usr/bin/env bash
# Download the raw SNCF dataset to data/ and print the facts needed for the README.
# Usage: bash src/ingest/download.sh
set -euo pipefail

SOURCE_URL="https://ressources.data.sncf.com/api/explore/v2.1/catalog/datasets/regularite-mensuelle-tgv-aqst/exports/csv?use_labels=true"
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
OUT="$ROOT/data/regularite_tgv.csv"

mkdir -p "$ROOT/data"
curl -fsSL -o "$OUT" "$SOURCE_URL"

SIZE=$(wc -c < "$OUT")
echo "downloaded_at_utc : $(date -u +%Y-%m-%dT%H:%M:%SZ)"
echo "size_bytes        : $SIZE"
echo "sha256            : $(sha256sum "$OUT" | cut -d' ' -f1)"
if [ "$SIZE" -lt 1000000 ] || [ "$SIZE" -gt 5000000 ]; then
  echo "ERROR: raw data must be between 1 MB and 5 MB" >&2
  exit 1
fi
