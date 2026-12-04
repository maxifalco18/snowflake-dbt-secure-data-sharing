{% macro audit_columns() -%}
    CURRENT_TIMESTAMP() AS _dbt_loaded_at_utc,
    '{{ invocation_id }}' AS _dbt_invocation_id
{%- endmacro %}
