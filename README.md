# SNCF TGV punctuality by route — end-to-end pipeline on Onyxia

## Authors
- JOUINI Houyem
- TODO_LASTNAME Firstname (teammate)

## Prerequisites
- Onyxia service `vscode-pyspark` (namespace `user-h-jouini-ece`) with `kubectl`, `aws` CLI and S3 credentials injected by Onyxia
- [uv](https://docs.astral.sh/uv/) (Python 3.12 and all libraries are installed from `pyproject.toml` / `uv.lock`: dbt-duckdb, DuckDB, optional PySpark)

## Dataset
| | |
|---|---|
| Name | Régularité mensuelle TGV par liaisons (AQST) — SNCF Voyageurs |
| URL | https://www.data.gouv.fr/datasets/regularite-mensuelle-tgv-par-liaisons (file: `regularite-mensuelle-tgv-aqst.csv`) |
| License | Open Database License (ODbL) |
| Downloaded | 2026-11-27 (sha256 `f04ac89b158fa7ff998154e476319c23e94f95340e01a275955bee20a40fde26`) |
| Size | 2 909 439 bytes (2.9 MB; CSV, `;`-separated, 26 columns, one row per month and route) |

## Problem statement
Which TGV routes had the lowest arrival punctuality over the period covered by the data, and which delay cause dominates on those routes?
Punctuality is the share of trains run (planned − cancelled) that arrived on time according to the SNCF composite threshold (5, 10 or 15 min depending on trip length).
The result is verified by recomputing it from the raw file with an independent implementation.

## S3 paths (bucket `user-h-jouini-ece`)
| Layer | Path |
|---|---|
| Raw (bronze) | `s3://user-h-jouini-ece/bigdata_project/bronze/regularite_tgv.csv` |
| Clean (silver) | `s3://user-h-jouini-ece/bigdata_project/silver/regularite_tgv.parquet` |
| Rejected rows | `s3://user-h-jouini-ece/bigdata_project/quarantine/regularite_tgv_rejected.parquet` |
| Quality report | `s3://user-h-jouini-ece/bigdata_project/quality/quality_report.parquet` |
| Final (gold) | `s3://user-h-jouini-ece/bigdata_project/gold/route_punctuality.parquet`, `.../gold/route_yearly.parquet` |

## Reproduction (Onyxia terminal, from the repository root)
```bash
# 0. get the code
git clone https://github.com/houyemjouini/bigdata_project.git && cd bigdata_project
# 1. bronze: Kubernetes Job downloads the CSV and uploads it unchanged to S3
bash k8s/create-s3-secret.sh                 # Secret from Onyxia's temporary S3 credentials
kubectl apply -f k8s/configmap-ingest.yaml
kubectl apply -f k8s/job-ingest-bronze.yaml
kubectl wait --for=condition=complete job/tgv-ingest-bronze --timeout=180s
kubectl logs job/tgv-ingest-bronze -c download && kubectl logs job/tgv-ingest-bronze -c upload
# 2-6. silver + quality + gold (dbt build with tests), results, S3 listing, independent verification
bash src/scripts/run_onyxia.sh
# optional: measurements used in the report
source src/scripts/onyxia_env.sh
uv run python src/benchmark/bench_formats.py --raw data/bronze_copy.csv --scale 100
uv run --group spark python src/benchmark/bench_spark.py --raw data/bronze_copy.csv
```
**Restart / re-run.** Every step is idempotent: the Job overwrites the same bronze key and dbt rewrites the Parquet files.
To re-run the Job: `kubectl delete job tgv-ingest-bronze` then apply it again. On `ExpiredToken` errors, restart the Onyxia service
(new credentials), then `bash k8s/create-s3-secret.sh`. Other bucket: `export TGV_BUCKET=<bucket>` and edit `k8s/configmap-ingest.yaml`.
Local development (Windows): `powershell -ExecutionPolicy Bypass -File src\scripts\run_local.ps1`.

**Results, data quality and technical choices:** see [ANALYSIS.md](ANALYSIS.md).
