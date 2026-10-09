#!/usr/bin/env bash
# Registers the Debezium connector, or updates it if it exists, then waits until the connector
# and its task both report RUNNING. PUT /connectors/<name>/config is create-or-update, so this
# is safe to run again.
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; . ./.env; set +a

url="http://127.0.0.1:${CONNECT_HOST_PORT:-48083}/connectors/cdc-starter"
config=$(sed -e "s|\${CDC_USER}|${CDC_USER}|g" \
             -e "s|\${CDC_PASSWORD}|${CDC_PASSWORD}|g" \
             -e "s|\${POSTGRES_DB}|${POSTGRES_DB}|g" connect/postgres-source.json)

curl -sf -X PUT -H "Content-Type: application/json" --data "$config" "$url/config" > /dev/null

status=""
for _ in $(seq 1 60); do
  status=$(curl -sf "$url/status" || true)
  if grep -q '"connector":{"state":"RUNNING"' <<<"$status" && grep -q '"tasks":\[{"id":0,"state":"RUNNING"' <<<"$status"; then
    echo "Connector and task are RUNNING."
    exit 0
  fi
  sleep 2
done
echo "The connector did not reach RUNNING. Last status:" >&2
echo "$status" >&2
exit 1
