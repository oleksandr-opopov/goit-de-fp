{#
  За замовчуванням dbt додає префікс схеми з profile (наприклад, main_silver).
  Тут використовуємо назву з +schema як є: silver і gold.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
