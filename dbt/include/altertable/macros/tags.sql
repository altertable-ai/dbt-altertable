{#
  Tags are only ever set: a tag removed from altertable_tags stays on the relation until the
  relation is rebuilt. Flight SQL accepts a single statement per round-trip, so each column
  gets its own ALTER.

  Microbatch models run this once per batch. Macros cannot tell which batch is the first, and
  dbt retry reruns only the failed batches, so every batch sets the tags; the server skips
  tags whose value is unchanged.
#}
{% macro altertable__apply_tags(relation, model, for_relation=true, for_columns=true) -%}
  {%- set taggable = relation.type in ['table', 'view'] and adapter.is_ducklake(relation) -%}
  {%- set relation_tags = config.get('altertable_tags') if for_relation else none -%}
  {%- set column_tags = {} -%}
  {%- if for_columns -%}
    {%- set persisted_dbt_tags = config.get('altertable_persist_column_tags') if taggable else none -%}
    {%- for column_name, column in (model.columns or {}).items() -%}
      {%- set tags = adapter.with_dbt_tags(column.get('altertable_tags'), column, persisted_dbt_tags) -%}
      {%- if tags -%}
        {%- do column_tags.update({column_name: tags}) -%}
      {%- endif -%}
    {%- endfor -%}
  {%- endif -%}
  {%- if for_relation and (relation_tags is none or relation_tags is mapping) and taggable -%}
    {%- set relation_tags = dict(relation_tags or {}) -%}
    {%- for name in relation_tags if name | lower == 'lineage' -%}
      {% do exceptions.raise_compiler_error(
        "The tag name '" ~ name ~ "' is reserved for the lineage dbt-altertable records."
      ) %}
    {%- endfor -%}
    {%- set builds_from_state = flags.WHICH == 'clone' or invocation_args_dict.get('defer') -%}
    {%- if not builds_from_state -%}
      {%- do relation_tags.update({'lineage': adapter.lineage(model.unique_id, graph) | tojson}) -%}
    {%- endif -%}
  {%- endif -%}
  {%- if not relation_tags and not column_tags -%}
    {{ return(none) }}
  {%- endif -%}

  {%- if relation.type not in ['table', 'view'] -%}
    {% do exceptions.raise_compiler_error(
      "altertable_tags is only supported on tables and views, but " ~ relation.render() ~ " is a " ~ relation.type ~ "."
    ) %}
  {%- endif -%}
  {%- if not adapter.is_ducklake(relation) -%}
    {% do exceptions.raise_compiler_error(
      "altertable_tags is only supported in DuckLake catalogs, but " ~ relation.database ~ " is not one."
    ) %}
  {%- endif -%}

  {%- set alter_relation = "alter " ~ relation.type ~ " " ~ relation.render() -%}
  {%- if relation_tags -%}
    {% do run_query(alter_relation ~ " set tag " ~ adapter.render_tag_assignments(relation_tags)) %}
  {%- endif -%}

  {%- if column_tags -%}
    {%- set existing_by_lower = altertable__columns_by_lower_name(relation) -%}
    {%- set missing = [] -%}
    {%- for column_name, tags in column_tags.items() -%}
      {%- set actual_name = existing_by_lower.get(column_name | lower) -%}
      {%- if actual_name is none -%}
        {%- do missing.append(column_name) -%}
      {%- else -%}
        {% do run_query(
          alter_relation ~ " alter column " ~ adapter.quote(actual_name)
          ~ " set tag " ~ adapter.render_tag_assignments(tags)
        ) %}
      {%- endif -%}
    {%- endfor -%}
    {%- if missing -%}
      {% do exceptions.warn(
        "In relation " ~ relation.render() ~ ": tags are set on columns that are not present in the database: "
        ~ missing | join(", ")
      ) %}
    {%- endif -%}
  {%- endif -%}
{%- endmacro %}
