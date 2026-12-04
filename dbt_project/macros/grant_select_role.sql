{% macro grant_select_role(role_name) -%}
    {% if target.name == 'prod' %}
        GRANT SELECT ON {{ this }} TO ROLE {{ role_name }}
    {% else %}
        SELECT 1
    {% endif %}
{%- endmacro %}
