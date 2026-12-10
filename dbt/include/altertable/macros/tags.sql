{#
  Tags are only ever set: a tag removed from altertable_tags stays on the relation until the
  relation is rebuilt. Flight SQL accepts a single statement per round-trip, so each column
  gets its own ALTER.

  Microbatch models run this once per batch. Macros cannot tell which batch is the first, and
  dbt retry reruns only the failed batches, so every batch sets the tags; the server skips
  tags whose value is unchanged.
#}
{% macro altertable__apply_tags(relation, model, for_relation=true, for_columns=true) -%}
  {%- set relation_tags = config.get('altertable_tags') if for_relation else none -%}
  {%- set column_tags = {} -%}
  {%- if for_columns -%}
    {%- for column_name, column in (model.columns or {}).items() if column.get('altertable_tags') -%}
      {%- do column_tags.update({column_name: column['altertable_tags']}) -%}
    {%- endfor -%}
  {%- endif -%}
  {%- if for_relation and (relation_tags is none or relation_tags is mapping)
      and relation.type in ['table', 'view'] and adapter.is_ducklake(relation) -%}
    {%- set relation_tags = dict(relation_tags or {}) -%}
    {%- for name in relation_tags if name | lower == 'lineage' -%}
      {% do exceptions.raise_compiler_error(
        "The tag name '" ~ name ~ "' is reserved for the lineage dbt-altertable records."
      ) %}
    {%- endfor -%}
    {%- set builds_from_state = flags.WHICH == 'clone' or invocation_args_dict.get('defer') -%}
    {%- if not builds_from_state -%}
      {%- set upstream = [] -%}
      {%- do altertable__append_upstream(
        altertable__parent_nodes(model), [altertable__relation(model)], upstream
      ) -%}
      {%- do relation_tags.update({'lineage': {
        'producer': 'altertable-ai/dbt-altertable',
        'inputs': altertable__parent_relations(model),
        'upstream': upstream
      } | tojson}) -%}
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
        "In relation " ~ relation.render() ~ ": altertable_tags are set on columns that are not present in the database: "
        ~ missing | join(", ")
      ) %}
    {%- endif -%}
  {%- endif -%}
{%- endmacro %}


{#
  Lists each ancestor once with its own parents, breadth first, so each one comes after a relation
  that lists it. seen starts with the built relation, so a source that names it ends the walk.
#}
{% macro altertable__append_upstream(nodes, seen, upstream) -%}
  {%- set next_nodes = [] -%}
  {%- for node in nodes -%}
    {%- set relation = altertable__relation(node) -%}
    {%- if relation not in seen -%}
      {%- do seen.append(relation) -%}
      {%- do upstream.append(dict(relation, inputs=altertable__parent_relations(node))) -%}
      {%- do next_nodes.extend(altertable__parent_nodes(node)) -%}
    {%- endif -%}
  {%- endfor -%}
  {%- if next_nodes -%}
    {%- do altertable__append_upstream(next_nodes, seen, upstream) -%}
  {%- endif -%}
{%- endmacro %}


{% macro altertable__parent_relations(node) -%}
  {%- set parents = [] -%}
  {%- for parent in altertable__parent_nodes(node) -%}
    {%- set relation = altertable__relation(parent) -%}
    {%- if relation not in parents -%}
      {%- do parents.append(relation) -%}
    {%- endif -%}
  {%- endfor -%}
  {{ return(parents) }}
{%- endmacro %}


{% macro altertable__parent_nodes(node) -%}
  {%- set parents = [] -%}
  {%- for unique_id in node.get('depends_on', {}).get('nodes', []) -%}
    {%- set parent = graph.nodes.get(unique_id) or graph.sources.get(unique_id) -%}
    {%- if parent and parent.resource_type == 'model' and parent.config.materialized == 'ephemeral' -%}
      {%- do parents.extend(altertable__parent_nodes(parent)) -%}
    {%- elif parent and parent.resource_type in ['model', 'seed', 'snapshot', 'source'] -%}
      {%- do parents.append(parent) -%}
    {%- endif -%}
  {%- endfor -%}
  {{ return(parents) }}
{%- endmacro %}


{% macro altertable__relation(node) -%}
  {{ return({
    'kind': 'relation',
    'catalog': node.database,
    'schema': node.schema,
    'table': node.identifier if node.resource_type == 'source' else node.alias
  }) }}
{%- endmacro %}
