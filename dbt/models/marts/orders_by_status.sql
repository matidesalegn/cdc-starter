-- Orders, amount and freshness by status. Grain: one row per status.
-- amount is a Decimal, so the sum is exact and needs no rounding.
select
    status,
    count()                 as order_count,
    sum(amount)             as total_amount,
    max(source_updated_at)  as last_change_at
from {{ ref('stg_orders') }}
group by status
