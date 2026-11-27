#!/usr/bin/env bash
# Environment for running the pipeline on Onyxia (vscode-pyspark service).
# Usage: source src/scripts/onyxia_env.sh
# Onyxia already exports AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_SESSION_TOKEN,
# AWS_DEFAULT_REGION and AWS_S3_ENDPOINT (temporary credentials: restart the service if expired).

export TGV_BUCKET="${TGV_BUCKET:-user-h-jouini-ece}"
export TGV_PREFIX="${TGV_PREFIX:-bigdata_project}"
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

# DuckDB wants the endpoint host without https://
export TGV_S3_ENDPOINT="${AWS_S3_ENDPOINT#https://}"
export TGV_S3_ENDPOINT="${TGV_S3_ENDPOINT#http://}"

export TGV_RAW_PATH="s3://${TGV_BUCKET}/${TGV_PREFIX}/bronze/regularite_tgv.csv"
export TGV_OUT_PREFIX="s3://${TGV_BUCKET}/${TGV_PREFIX}"
export TGV_DUCKDB_PATH="${ROOT}/output/tgv.duckdb"
mkdir -p "${ROOT}/output"

echo "namespace : ${KUBERNETES_NAMESPACE:-?}"
echo "date      : $(date '+%Y-%m-%d %H:%M:%S %Z')"
echo "raw       : ${TGV_RAW_PATH}"
echo "outputs   : ${TGV_OUT_PREFIX}/{silver,gold,quarantine,quality}/"
echo "endpoint  : ${TGV_S3_ENDPOINT}"
