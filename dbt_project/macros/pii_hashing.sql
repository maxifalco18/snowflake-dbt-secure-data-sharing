{% macro hash_pii_email(column_expr) -%}
    {# Deterministically normalize and hash an email for clean-room matching without exposing PII.
       CLEAN_ROOM_PII_SALT has no default on purpose: a missing salt must stop the build. #}
    SHA2(
        CONCAT('{{ env_var('CLEAN_ROOM_PII_SALT') }}', ':', LOWER(TRIM({{ column_expr }}))),
        256
    )
{%- endmacro %}
