{#
  Which raw batches a model reads:
    incremental run -> only the batch of this DAG run
    first build / --full-refresh -> every batch up to it (replays the whole history in one go)
#}
{% macro batch_filter(column='batch_id') -%}
    {%- if is_incremental() -%}
        {{ column }} = '{{ var("batch_id") }}'::date
    {%- else -%}
        {{ column }} <= '{{ var("batch_id") }}'::date
    {%- endif -%}
{%- endmacro %}
