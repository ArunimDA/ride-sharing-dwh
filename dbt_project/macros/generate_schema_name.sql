{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        ride_silver
    {%- elif custom_schema_name.startswith('ride_') -%}
        {{ custom_schema_name | trim }}
    {%- else -%}
        ride_{{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}