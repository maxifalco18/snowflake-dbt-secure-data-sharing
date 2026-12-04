{% macro hash_pii_email(column_expr, salt_var='pii_salt') -%}
    {# Deterministically normalize and hash an email for clean-room matching without exposing PII. #}
    SHA2(
        CONCAT('{{ var(salt_var) }}', ':', LOWER(TRIM({{ column_expr }}))),
        256
    )
{%- endmacro %}
