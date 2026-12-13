#!/bin/sh
# Step 7: registers every jobs/sql/*.sql file as an Athena saved query (named
# query) on the gold database, runs each one through Athena, and writes the
# results to jobs/sql/results/<name>.txt.
# Idempotent: a saved query with the same name is replaced.
#
# Run once the stack is up and the gold container has finished:
#   docker exec spark-iceberg sh /home/iceberg/jobs/athena_serve.sh
set -u

DB=gold
SQL_DIR="$(cd "$(dirname "$0")" && pwd)/sql"
OUT_DIR="$SQL_DIR/results"
mkdir -p "$OUT_DIR"

delete_existing() {
  for id in $(aws athena list-named-queries --query 'NamedQueryIds[]' --output text); do
    existing=$(aws athena get-named-query --named-query-id "$id" \
      --query NamedQuery.Name --output text 2>/dev/null || true)
    if [ "$existing" = "$1" ]; then
      aws athena delete-named-query --named-query-id "$id" >/dev/null
    fi
  done
}

fail=0
for f in "$SQL_DIR"/*.sql; do
  name=$(basename "$f" .sql)
  sql=$(cat "$f")

  delete_existing "$name"
  aws athena create-named-query \
    --name "$name" \
    --database "$DB" \
    --description "$(sed -n '1s/^-- *//p' "$f")" \
    --query-string "$sql" >/dev/null
  echo "[athena] saved query: $name"

  qid=$(aws athena start-query-execution \
    --query-string "$sql" \
    --query-execution-context Database=$DB \
    --result-configuration OutputLocation=s3://athena-results/ \
    --query QueryExecutionId --output text)

  state=QUEUED
  while [ "$state" = "QUEUED" ] || [ "$state" = "RUNNING" ]; do
    sleep 1
    state=$(aws athena get-query-execution --query-execution-id "$qid" \
      --query QueryExecution.Status.State --output text)
  done

  if [ "$state" = "SUCCEEDED" ]; then
    aws athena get-query-results --query-execution-id "$qid" --output json |
      python3 -c '
import json, sys
rows = json.load(sys.stdin)["ResultSet"]["Rows"]
table = [[c.get("VarCharValue", "") for c in r["Data"]] for r in rows]
widths = [max(len(r[i]) for r in table) for i in range(len(table[0]))]
for r in table:
    print("  ".join(v.ljust(w) for v, w in zip(r, widths)))
' > "$OUT_DIR/$name.txt"
    echo "[athena] $name: ok -> sql/results/$name.txt"
    cat "$OUT_DIR/$name.txt"
  else
    reason=$(aws athena get-query-execution --query-execution-id "$qid" \
      --query QueryExecution.Status.StateChangeReason --output text)
    echo "[athena] $name: $state - $reason"
    fail=1
  fi
done

echo "[athena] saved queries now registered:"
for id in $(aws athena list-named-queries --query 'NamedQueryIds[]' --output text); do
  aws athena get-named-query --named-query-id "$id" --query NamedQuery.Name --output text
done
exit $fail