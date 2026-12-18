#!/usr/bin/env bash
# Sets the Schema Registry's compatibility rule, then registers (or updates) the Debezium Postgres
# source connector. Safe to re-run.
# Credentials come from .env and are substituted at registration time, so they never live in git.
set -euo pipefail

cd "$(dirname "$0")/.."
set -a; source .env; set +a

CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"
SCHEMA_REGISTRY_URL="${SCHEMA_REGISTRY_URL:-http://localhost:18081}"
COMPATIBILITY=FULL_TRANSITIVE

# The data contract's rule, set as the registry's default so it covers every subject, including
# tables added later. FULL_TRANSITIVE: a schema change must be readable both ways (old consumers can
# read new messages, new consumers can read old ones) against every earlier version, not just the last.
# Set before the connector starts, so Debezium's first schemas are already checked against it.
curl -sf -X PUT -H "Content-Type: application/vnd.schemaregistry.v1+json" \
     --data "{\"compatibility\": \"$COMPATIBILITY\"}" "$SCHEMA_REGISTRY_URL/config" > /dev/null
echo "Schema Registry compatibility: $COMPATIBILITY"
NAME=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["name"])' connect/tickets-postgres-source.json)

# PUT /connectors/<name>/config creates or updates, which makes this idempotent.
python3 -c 'import json,os,sys; print(json.dumps(json.loads(os.path.expandvars(open(sys.argv[1]).read()))["config"]))' \
    connect/tickets-postgres-source.json \
  | curl -sf -X PUT -H "Content-Type: application/json" --data @- "$CONNECT_URL/connectors/$NAME/config" > /dev/null

echo "Registered $NAME. Status:"
sleep 3
curl -sf "$CONNECT_URL/connectors/$NAME/status"
echo
