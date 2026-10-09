-- Orders, amount and freshness by status. Grain: one row per status.
select
    status,
    count()                 as order_count,
    round(sum(amount), 2)   as total_amount,
    max(source_updated_at)  as last_change_at
from {{ ref('stg_orders') }}
group by status
