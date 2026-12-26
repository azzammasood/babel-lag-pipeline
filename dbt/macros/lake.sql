{# Gold tables: Delta files read by delta_scan. #}
{% macro lake(table) -%}
  delta_scan('{{ env_var("BABEL_DATA", "../data") }}/lake/gold/{{ table }}')
{%- endmacro %}
