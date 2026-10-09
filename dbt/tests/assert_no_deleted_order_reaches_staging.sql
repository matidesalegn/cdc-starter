-- A delete arrives as a row whose non-key columns are empty. If the delete filter in the
-- current_state macro were ever lost, those rows would reach staging with an empty status
-- and a zero timestamp. Any row returned here fails the build.
select order_id
from {{ ref('stg_orders') }}
where status = '' or toYear(source_updated_at) = 1970
