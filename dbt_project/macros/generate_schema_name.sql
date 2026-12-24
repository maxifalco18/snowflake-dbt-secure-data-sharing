{# Use the configured schema as is. dbt's default would prefix it with the target
   schema (STAGING_ANALYTICS), which the Snowflake scripts do not know about. #}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {{ (custom_schema_name or target.schema) | trim }}
{%- endmacro %}
