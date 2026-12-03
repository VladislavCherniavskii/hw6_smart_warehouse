#!/usr/bin/env bash
set -euo pipefail

HOST="${CASSANDRA_MIGRATION_HOST:-cassandra-1}"
CQL_FILE="/app/scripts/schema.cql"

ready=0
for attempt in $(seq 1 90); do
    if cqlsh "$HOST" -e "SELECT release_version FROM system.local" >/dev/null 2>&1; then
        ready=1
        break
    fi
    echo "Waiting for Cassandra at ${HOST} (${attempt}/90)..."
    sleep 3
done

if [[ "$ready" -ne 1 ]]; then
    echo "Cassandra did not become ready at ${HOST}." >&2
    exit 1
fi

cqlsh "$HOST" -f "$CQL_FILE"
echo "Cassandra schema migration completed."
