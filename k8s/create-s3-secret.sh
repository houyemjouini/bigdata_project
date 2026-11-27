#!/usr/bin/env bash
# Creates (or refreshes) the Secret "tgv-s3" from the temporary S3 credentials
# that Onyxia exports in the vscode-pyspark service. Nothing is written to Git.
# Re-run it whenever the credentials expire (ExpiredToken errors).
# Usage: bash k8s/create-s3-secret.sh
set -euo pipefail

ENDPOINT="${AWS_S3_ENDPOINT}"
case "$ENDPOINT" in http*) ;; *) ENDPOINT="https://${ENDPOINT}" ;; esac

kubectl create secret generic tgv-s3 \
  --from-literal=AWS_ACCESS_KEY_ID="${AWS_ACCESS_KEY_ID}" \
  --from-literal=AWS_SECRET_ACCESS_KEY="${AWS_SECRET_ACCESS_KEY}" \
  --from-literal=AWS_SESSION_TOKEN="${AWS_SESSION_TOKEN:-}" \
  --from-literal=AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION:-us-east-1}" \
  --from-literal=AWS_S3_ENDPOINT_URL="${ENDPOINT}" \
  --dry-run=client -o yaml | kubectl apply -f -

kubectl get secret tgv-s3
