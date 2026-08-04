#!/usr/bin/env bash
set -euo pipefail

if [ $# -ne 1 ]; then
  echo "Usage: ./run_one_sql.sh file.sql"
  exit 1
fi

WG="$(terraform output -raw athena_workgroup)"
DB="$(terraform output -raw glue_database)"
SQL_FILE="$1"

qid=$(aws athena start-query-execution \
  --work-group "$WG" \
  --query-execution-context "Database=$DB" \
  --query-string "$(cat "$SQL_FILE")" \
  --query 'QueryExecutionId' \
  --output text)

echo "Submitted query $qid to workgroup $WG database $DB using $SQL_FILE"

while :; do
  state=$(aws athena get-query-execution \
    --query-execution-id "$qid" \
    --query 'QueryExecution.Status.State' \
    --output text)

  case "$state" in
    SUCCEEDED|FAILED|CANCELLED) break ;;
  esac

  sleep 2
done

echo "Status: $state"

if [ "$state" = "SUCCEEDED" ]; then
  aws athena get-query-results \
    --query-execution-id "$qid" \
    --output table
else
  aws athena get-query-execution \
    --query-execution-id "$qid" \
    --query 'QueryExecution.Status.StateChangeReason' \
    --output text
  exit 1
fi
