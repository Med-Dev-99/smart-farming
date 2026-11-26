#!/bin/bash
# Runs once, on an empty data volume: Dagster's database, then the raw layer in the farm database.
set -euo pipefail
for f in /docker-entrypoint-initdb.d/sql/*.sql; do
  echo "applying $f"
  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" -f "$f"
done
