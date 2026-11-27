#!/usr/bin/env bash
# Full run on Onyxia, after the bronze file was uploaded by the Kubernetes Job (k8s/).
# Every step prints the namespace and the date so that terminal screenshots are valid evidence.
# Usage: bash src/scripts/run_onyxia.sh
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$ROOT"
source src/scripts/onyxia_env.sh
AWS="aws s3 --endpoint-url https://${TGV_S3_ENDPOINT}"

step() { echo; echo "===== $1 | ns=${KUBERNETES_NAMESPACE:-?} | $(date '+%Y-%m-%d %H:%M:%S') ====="; }

step "1. bronze content on S3"
$AWS ls "s3://${TGV_BUCKET}/${TGV_PREFIX}/bronze/"

step "2. dbt build (silver + quality + gold, with tests)"
uv run python src/scripts/run_dbt.py build --project-dir src/dbt_tgv --profiles-dir src/dbt_tgv --target onyxia

step "3. quality report (rows affected by each issue)"
uv run python src/scripts/show_results.py quality

step "4. gold result: 10 worst routes, then yearly trend of the 3 worst"
uv run python src/scripts/show_results.py gold
uv run python src/scripts/show_results.py yearly

step "5. processed data on S3"
$AWS ls --recursive "s3://${TGV_BUCKET}/${TGV_PREFIX}/"

step "6. independent verification (python csv module vs dbt gold)"
mkdir -p data
$AWS cp "s3://${TGV_BUCKET}/${TGV_PREFIX}/bronze/regularite_tgv.csv" data/bronze_copy.csv
sha256sum data/bronze_copy.csv
uv run python src/verify/verify_gold.py --raw data/bronze_copy.csv \
    --gold "${TGV_OUT_PREFIX}/gold/route_punctuality.parquet"
