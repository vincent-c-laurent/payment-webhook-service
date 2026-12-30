#!/usr/bin/env bash
# Builds the service, then runs the simulated batch and the load test, each on its own empty database.
# Run through with-postgres.sh:  scripts/with-postgres.sh scripts/simulate.sh
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p bin results && rm -f simulate.log
go build -o bin/ ./cmd/server ./cmd/simulate
for db in batch load; do
  psql -q "$TEST_DATABASE_URL" -c "DROP DATABASE IF EXISTS $db" -c "CREATE DATABASE $db"
  echo "== $db"
  DATABASE_URL="${TEST_DATABASE_URL%/postgres\?*}/$db?sslmode=disable" bin/simulate $db -out results/$db.json
done
