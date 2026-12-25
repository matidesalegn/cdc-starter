#!/usr/bin/env bash
# Tests for check.sh itself, with no containers: docker and curl are replaced by stand-ins that
# return canned answers. A check that cannot fail proves nothing, so every case but the first
# plants one fault and expects check.sh to report it. The SQL is not run here: `make demo` does that.
set -euo pipefail
cd "$(dirname "$0")/.."

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/scripts" "$work/bin"
cp scripts/check.sh "$work/scripts/"
cp .env.example "$work/.env"

# The query is the last argument. A query that never reads the amount or the customer cannot see
# that they are wrong, so the stand-in only shows a column that the query names.
cat > "$work/bin/docker" <<'STUB'
#!/usr/bin/env bash
query=${!#}
side=warehouse; [[ "$*" == *psql* ]] && side=source
orders=$SOURCE_ORDERS; [[ $side == warehouse ]] && orders=$WAREHOUSE_ORDERS
case "$query" in
  *cdc_heartbeat*) echo "$LAG" ;;
  "SELECT count("*) tr ',' '\n' <<<"$orders" | grep -c . ;;
  *) out=""
     IFS=',' read -ra rows <<<"$orders"
     for row in "${rows[@]}"; do
       IFS=':' read -r id customer status amount <<<"$row"
       line=$id
       [[ $query == *customer_id* ]] && line+=":$customer"
       line+=":$status"
       [[ $query == *amount* ]] && line+=":$amount"
       out+="${out:+,}$line"
     done
     echo "$out" ;;
esac
STUB
cat > "$work/bin/curl" <<'STUB'
#!/usr/bin/env bash
echo "{\"name\":\"cdc-starter\",\"connector\":{\"state\":\"$CONNECTOR\",\"worker_id\":\"connect:8083\"},\"tasks\":[{\"id\":0,\"state\":\"$TASK\",\"worker_id\":\"connect:8083\"}],\"type\":\"source\"}"
STUB
chmod +x "$work/bin/docker" "$work/bin/curl"

failed=0
good="1:101:paid:25.00,2:102:placed:40.50"
# expect <pass|fail> <what the case is> [NAME=value ...]
expect() {
  local want=$1 name=$2 got=pass; shift 2
  env PATH="$work/bin:$PATH" CONNECTOR=RUNNING TASK=RUNNING LAG=3 \
    SOURCE_ORDERS="$good" WAREHOUSE_ORDERS="$good" "$@" "$work/scripts/check.sh" > "$work/out" 2>&1 || got=fail
  if [[ $got == "$want" ]]; then echo "PASS  $name"; else echo "FAIL  $name: check.sh said $got"; sed 's/^/      /' "$work/out"; failed=1; fi
}

expect pass "a healthy pipeline passes"
expect fail "a missing order is caught"           WAREHOUSE_ORDERS="1:101:paid:25.00"
expect fail "an order that should be gone is caught" WAREHOUSE_ORDERS="$good,4:103:placed:99.90"
expect fail "a stale status is caught"            WAREHOUSE_ORDERS="1:101:placed:25.00,2:102:placed:40.50"
expect fail "a wrong amount is caught"            WAREHOUSE_ORDERS="1:101:paid:0.00,2:102:placed:40.50"
expect fail "a wrong customer is caught"          WAREHOUSE_ORDERS="1:999:paid:25.00,2:102:placed:40.50"
expect fail "a paused connector is caught"        CONNECTOR=PAUSED TASK=PAUSED
expect fail "a failed task is caught"             TASK=FAILED
expect fail "a task with no worker is caught"     TASK=UNASSIGNED
expect fail "a late heartbeat is caught"          LAG=61
expect fail "a missing heartbeat is caught"       LAG=-1

# Money must stay exact from the source to the mart: no floating point on the wire or in the table.
if grep -q '"decimal.handling.mode": "string"' connect/postgres-source.json \
   && grep -qE '^ +amount +Decimal\(12, 2\),' clickhouse/init.sql && ! grep -q "JSONExtractFloat" clickhouse/init.sql; then
  echo "PASS  amounts are decimals from the source to the warehouse"
else
  echo "FAIL  an amount passes through a floating point type"; failed=1
fi

exit "$failed"
