#!/bin/bash
# ---------------------------------------------------------------------------
# Runs once on first init of the demo database (docker-entrypoint-initdb.d).
#   1. Applies migrations/*.sql in order and records them in schema_migrations,
#      so `npm run migrate:status` agrees with what is installed.
#   2. Creates a least-privilege monitoring role (member of pg_monitor).
#   3. Loads the seed dataset.
# ---------------------------------------------------------------------------
set -euo pipefail

PSQL=(psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB")

"${PSQL[@]}" -c "CREATE TABLE IF NOT EXISTS schema_migrations (
  filename TEXT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT now())"

for f in /migrations/*.sql; do
  name="$(basename "$f")"
  echo "demo init: applying $name"
  "${PSQL[@]}" --single-transaction -f "$f" \
    -c "INSERT INTO schema_migrations (filename) VALUES ('$name')"
done

"${PSQL[@]}" -v monitor_pw="$DEMO_MONITOR_PASSWORD" <<'EOSQL'
CREATE ROLE pgpulse_monitor LOGIN PASSWORD :'monitor_pw';
GRANT pg_monitor TO pgpulse_monitor;
EOSQL

echo "demo init: seeding"
"${PSQL[@]}" -f /seed.sql
echo "demo init: done"
