{# Every materialization calls persist_docs once its relation is built, inside the transaction that builds it. #}
{% macro altertable__persist_docs(relation, model, for_relation, for_columns) -%}
  {% do default__persist_docs(relation, model, for_relation, for_columns) %}
  {% do altertable__apply_tags(relation, model, for_relation, for_columns) %}
{%- endmacro %}


{% macro altertable__alter_relation_comment(relation, comment) -%}
  {% set escaped_comment = duckdb_escape_comment(comment) %}
  comment on {{ relation.type }} {{ relation }} is {{ escaped_comment }}
{%- endmacro %}


{#
  default__persist_docs assigns this macro's return value to run_query().
  We run each COMMENT ON COLUMN via run_query inside the macro so Flight SQL gets
  one statement per round-trip; the outer run_query then receives an empty string and skips.
#}
{% macro altertable__alter_column_comment(relation, column_dict) -%}
  {%- set existing_columns = adapter.get_columns_in_relation(relation) | map(attribute="name") | list -%}
  {%- set existing_lower_map = {} -%}
  {%- for col in existing_columns -%}
    {% do existing_lower_map.update({col|lower: col}) %}
  {%- endfor -%}
  {%- for column_name in column_dict -%}
    {%- set actual_name = existing_lower_map.get(column_name|lower, none) -%}
    {%- if actual_name is not none -%}
      {%- set col_comment = column_dict[column_name]['description'] -%}
      {%- set escaped_comment = duckdb_escape_comment(col_comment) -%}
      {%- set col_ref = adapter.quote(actual_name) if column_dict[column_name]['quote'] else actual_name -%}
      {%- set _comment_sql -%}
comment on column {{ relation }}.{{ col_ref }} is {{ escaped_comment }}
      {%- endset -%}
      {% do run_query(_comment_sql) %}
    {%- endif -%}
  {%- endfor -%}
{%- endmacro %}
