-- The current state of each order: one row per order_id, deletes removed.
with current_state as (
    {{ current_state('raw', 'orders') }}
)

select
    order_id,
    customer_id,
    status,
    amount,
    src_updated_at  as source_updated_at,
    _version        as cdc_version,
    _synced_at      as cdc_synced_at
from current_state
