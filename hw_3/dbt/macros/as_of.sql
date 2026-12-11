{# as_of day and the moment right after it: everything with time < cutoff is "known by as_of" #}
{% macro as_of_date() -%}
    '{{ var("as_of") }}'::date
{%- endmacro %}

{% macro as_of_cutoff() -%}
    ('{{ var("as_of") }}'::date + 1)::timestamp
{%- endmacro %}
