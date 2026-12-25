#!/usr/bin/env bash
# The checks infrastructure metrics do not give you. Exits non-zero when any of them fails.
#   1. The connector and its task are RUNNING, from the Kafka Connect API.
#   2. Row counts agree, and every order has the same customer, status and amount in both.
#   3. Lag, measured against the heartbeat, is under the limit.
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; . ./.env; set +a

LAG_LIMIT_SECONDS=${LAG_LIMIT_SECONDS:-60}
failed=0
pass() { echo "PASS  $1"; }
fail() { echo "FAIL  $1"; failed=1; }

source_sql() { docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -qAt -c "$1"; }
warehouse_sql() { docker compose exec -T clickhouse clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" -q "$1"; }

# 1. Connector health.
status=$(curl -sf "http://127.0.0.1:${CONNECT_HOST_PORT:-48083}/connectors/cdc-starter/status" || true)
if grep -q '"connector":{"state":"RUNNING"' <<<"$status" && grep -q '"tasks":\[{"id":0,"state":"RUNNING"' <<<"$status"; then
  pass "connector and task RUNNING"
else
  fail "connector not healthy: ${status:-no response}"
fi

# 2. Reconciliation: counts, then every order column by column. Comparing the status alone would
#    pass a warehouse that holds the wrong amount.
src_count=$(source_sql "SELECT count(*) FROM app.orders;")
wh_count=$(warehouse_sql "SELECT count() FROM raw.orders FINAL WHERE _is_deleted = 0")
if [[ "$src_count" == "$wh_count" ]]; then
  pass "row counts agree ($src_count)"
else
  fail "row counts differ: source $src_count, warehouse $wh_count"
fi
src_orders=$(source_sql "SELECT coalesce(string_agg(concat_ws(':', order_id, customer_id, status, amount), ',' ORDER BY order_id), '') FROM app.orders;")
wh_orders=$(warehouse_sql "SELECT arrayStringConcat(groupArray(concat(toString(order_id), ':', toString(customer_id), ':', status, ':', toDecimalString(amount, 2))), ',')
                           FROM (SELECT order_id, customer_id, status, amount FROM raw.orders FINAL WHERE _is_deleted = 0 ORDER BY order_id)")
if [[ "$src_orders" == "$wh_orders" ]]; then
  pass "every order matches in both (customer, status, amount)"
else
  fail "orders differ: source [$src_orders], warehouse [$wh_orders]"
fi

# 3. Lag against the heartbeat. No heartbeat yet means no data, which is not the same as zero lag.
lag=$(warehouse_sql "SELECT if(count() = 0, -1, dateDiff('second', max(beat_at), now64(6, 'UTC'))) FROM raw.cdc_heartbeat FINAL")
if [[ "$lag" == "-1" ]]; then
  fail "no heartbeat has reached the warehouse yet"
elif (( lag <= LAG_LIMIT_SECONDS )); then
  pass "heartbeat lag ${lag}s (limit ${LAG_LIMIT_SECONDS}s)"
else
  fail "heartbeat lag ${lag}s is over the limit of ${LAG_LIMIT_SECONDS}s"
fi

exit "$failed"
