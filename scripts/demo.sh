#!/usr/bin/env bash
# Makes a few changes in the source (inserts, updates and a delete), then waits until the
# warehouse shows exactly the same orders. Safe to run more than once.
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; . ./.env; set +a

source_sql() { docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -qAt -c "$1"; }
warehouse_sql() { docker compose exec -T clickhouse clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" -q "$1"; }

echo "Inserting five orders"
source_sql "INSERT INTO app.orders (order_id, customer_id, status, amount) VALUES
  (1, 101, 'placed', 25.00), (2, 102, 'placed', 40.50), (3, 101, 'paid', 12.75),
  (4, 103, 'placed', 99.90), (5, 104, 'paid', 5.00)
  ON CONFLICT (order_id) DO NOTHING;"

echo "Updating two of them"
source_sql "UPDATE app.orders SET status = 'paid' WHERE order_id = 1;"
source_sql "UPDATE app.orders SET status = 'shipped' WHERE order_id = 3;"

echo "Deleting one"
source_sql "DELETE FROM app.orders WHERE order_id = 4;"

echo "Waiting for the warehouse to match the source"
expected=$(source_sql "SELECT string_agg(concat_ws(':', order_id, customer_id, status, amount), ',' ORDER BY order_id) FROM app.orders;")
actual=""
for _ in $(seq 1 60); do
  actual=$(warehouse_sql "SELECT arrayStringConcat(groupArray(concat(toString(order_id), ':', toString(customer_id), ':', status, ':', toDecimalString(amount, 2))), ',')
                          FROM (SELECT order_id, customer_id, status, amount FROM raw.orders FINAL WHERE _is_deleted = 0 ORDER BY order_id)")
  if [[ "$actual" == "$expected" ]]; then
    echo "The warehouse matches the source: $actual"
    exit 0
  fi
  sleep 1
done
echo "The warehouse did not catch up." >&2
echo "  source:    $expected" >&2
echo "  warehouse: $actual" >&2
exit 1
