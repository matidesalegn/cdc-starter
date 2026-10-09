{#-
  The current state of a CDC landing table, in exactly one place.

  FINAL collapses the versions a ReplacingMergeTree keeps until its next merge; without it,
  counts come out high and joins fan out. The delete filter keeps tombstones out; without it,
  a deleted row can come back with its other columns empty. Neither mistake raises an error,
  which is why every model reads through this macro instead of repeating it.
-#}
{% macro current_state(source_name, table_name) %}
    select *
    from {{ source(source_name, table_name) }} final
    where _is_deleted = 0
{% endmacro %}
