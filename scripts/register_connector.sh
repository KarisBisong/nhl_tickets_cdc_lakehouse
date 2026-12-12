#!/usr/bin/env bash
# Registers (or updates) the Debezium Postgres source connector. Safe to re-run.
# Credentials come from .env and are substituted at registration time, so they never live in git.
set -euo pipefail

cd "$(dirname "$0")/.."
set -a; source .env; set +a

CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"
NAME=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["name"])' connect/tickets-postgres-source.json)

# PUT /connectors/<name>/config creates or updates, which makes this idempotent.
python3 -c 'import json,os,sys; print(json.dumps(json.loads(os.path.expandvars(open(sys.argv[1]).read()))["config"]))' \
    connect/tickets-postgres-source.json \
  | curl -sf -X PUT -H "Content-Type: application/json" --data @- "$CONNECT_URL/connectors/$NAME/config" > /dev/null

echo "Registered $NAME. Status:"
sleep 3
curl -sf "$CONNECT_URL/connectors/$NAME/status"
echo
