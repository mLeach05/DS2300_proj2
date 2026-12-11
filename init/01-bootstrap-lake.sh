#!/bin/sh
# Runs in the spark-iceberg container before Jupyter starts (see
# docker-compose.yaml); the Floci image has no AWS CLI. Creates the boston and
# athena-results buckets and the silver and gold Glue databases.
# Idempotent: safe to rerun on every container start.
set -eu

ENDPOINT="${AWS_ENDPOINT_URL:-http://localhost:4566}"
# spark-iceberg's healthcheck looks for this file, and extract and clean wait for
# that check. Clear it first so a restart is not healthy before this run finishes.
DONE_MARKER=/tmp/bootstrap-done
rm -f "$DONE_MARKER"

ensure_bucket() {
  if aws --endpoint-url "$ENDPOINT" s3api head-bucket --bucket "$1" >/dev/null 2>&1; then
    echo "[bootstrap] s3://$1 exists"
  else
    echo "[bootstrap] creating s3://$1"
    aws --endpoint-url "$ENDPOINT" s3 mb "s3://$1"
  fi
}

ensure_database() {
  if aws --endpoint-url "$ENDPOINT" glue get-database --name "$1" >/dev/null 2>&1; then
    echo "[bootstrap] Glue database '$1' exists"
  else
    echo "[bootstrap] creating Glue database '$1'"
    aws --endpoint-url "$ENDPOINT" glue create-database \
      --database-input "{\"Name\":\"$1\",\"Description\":\"boston $1\",\"LocationUri\":\"s3://boston/$1\"}"
  fi
}
ensure_bucket boston

ensure_bucket athena-results

ensure_database silver

ensure_database gold

touch "$DONE_MARKER"
echo "[bootstrap] done"
