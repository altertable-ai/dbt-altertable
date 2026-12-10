from __future__ import annotations

import json
import shutil
from collections.abc import Iterator
from typing import Any

import pytest

from tests.integration._helpers import DbtProject, quoted_ident, sql_string_literal

TABLE_MODEL = "tags_table"
VIEW_MODEL = "tags_view"
INC_MODEL = "tags_inc"
SEED = "tags_seed"

TABLE_YML = f"""\
version: 2

models:
  - name: {TABLE_MODEL}
    columns:
      - name: email
        altertable_tags:
          pii: true
      - name: ghost
        altertable_tags:
          pii: true
"""

VIEW_YML = f"""\
version: 2

models:
  - name: {VIEW_MODEL}
    config:
      altertable_tags:
        layer: presentation
    columns:
      - name: email
        altertable_tags:
          pii: "true"
"""

INC_SQL = """\
{{ config(
    materialized='incremental',
    incremental_strategy='append',
    altertable_tags={'layer': 'marts'},
) }}
{% if not is_incremental() %}
select 1 as id, 'a@example.com' as email
{% else %}
select 2 as id, 'b@example.com' as email
{% endif %}
"""

INC_YML = f"""\
version: 2

models:
  - name: {INC_MODEL}
    columns:
      - name: email
        altertable_tags:
          pii: "true"
"""

SNAPSHOT = "tags_snapshot"

SNAPSHOT_SQL = f"""\
{{% snapshot {SNAPSHOT} %}}
{{{{ config(
    unique_key='id',
    strategy='check',
    check_cols='all',
    altertable_tags={{'layer': 'history'}},
) }}}}
select * from {{{{ ref('{SEED}') }}}}
{{% endsnapshot %}}
"""

SEED_YML = f"""\
version: 2

seeds:
  - name: {SEED}
    config:
      altertable_tags:
        source: csv
    columns:
      - name: email
        altertable_tags:
          pii: "true"
"""


PARENT_MODEL = "tags_parent"
PARENT_ALIAS = "tags_parent_alias"
EPHEMERAL_MODEL = "tags_ephemeral"
CHILD_MODEL = "tags_child"
SOURCE_IDENTIFIER = "tags_source_table"

SOURCE_YML = f"""\
version: 2

sources:
  - name: raw
    schema: "{{{{ target.schema }}}}"
    tables:
      - name: events
        identifier: {SOURCE_IDENTIFIER}
"""


def _where(dbt_project: DbtProject, name_column: str, name: str) -> str:
    return (
        f"where lower(database_name) = lower({sql_string_literal(dbt_project.db)}) "
        f"and lower(schema_name) = lower({sql_string_literal(dbt_project.schema)}) "
        f"and lower({name_column}) = lower({sql_string_literal(name)})"
    )


def relation_tags(client: Any, dbt_project: DbtProject, name: str, *, view: bool = False) -> dict:
    catalog, name_column = (
        ("duckdb_views()", "view_name") if view else ("duckdb_tables()", "table_name")
    )
    rows = (
        client.query(f"select tags from {catalog} {_where(dbt_project, name_column, name)}")
        .read_all()
        .to_pylist()
    )
    assert len(rows) == 1, rows
    return {
        name: json.loads(value) if name == "lineage" else value for name, value in rows[0]["tags"]
    }


def lineage(*inputs: dict[str, str]) -> dict[str, Any]:
    """The lineage of a relation whose parents have no parents."""
    return {
        "producer": "altertable-ai/dbt-altertable",
        "inputs": list(inputs),
        "upstream": [{**relation, "inputs": []} for relation in inputs],
    }


def parent(dbt_project: DbtProject, table: str) -> dict[str, str]:
    return {
        "kind": "relation",
        "catalog": dbt_project.db,
        "schema": dbt_project.schema,
        "table": table,
    }


def column_tags(client: Any, dbt_project: DbtProject, name: str) -> dict[str, dict]:
    rows = (
        client.query(
            "select column_name, tags from duckdb_columns() "
            f"{_where(dbt_project, 'table_name', name)} order by column_index"
        )
        .read_all()
        .to_pylist()
    )
    return {row["column_name"]: dict(row["tags"]) for row in rows}


@pytest.mark.altertable_integration
def test_table_tags_merge_config_levels_and_match_columns_case_insensitively(
    dbt_project: DbtProject, flight_client: Any
) -> None:
    dbt_project.write_project_yml(
        models={
            "+materialized": "table",
            "+altertable_tags": {"owner": "data", "layer": "project"},
        },
    )
    dbt_project.write_model(
        TABLE_MODEL,
        "{{ config(altertable_tags={'layer': 'core', 'governance.tags.domain': 'core'}) }}\n"
        "select 1 as id, 'a@example.com' as \"Email\"\n",
    )
    dbt_project.write_models_yml("_tags_table", TABLE_YML)

    dbt_project.run("run", "--select", TABLE_MODEL)
    rebuild = dbt_project.run("run", "--select", TABLE_MODEL)

    assert relation_tags(flight_client, dbt_project, TABLE_MODEL) == {
        "owner": "data",
        "layer": "core",
        "governance.tags.domain": "core",
        "lineage": lineage(),
    }
    assert column_tags(flight_client, dbt_project, TABLE_MODEL) == {
        "id": {},
        "Email": {"pii": "true"},
    }
    assert "not present in the database: ghost" in rebuild.stdout


@pytest.mark.altertable_integration
def test_view_and_view_column_tags(dbt_project: DbtProject, flight_client: Any) -> None:
    dbt_project.write_project_yml()
    dbt_project.write_model(
        VIEW_MODEL,
        "{{ config(materialized='view') }}\nselect 1 as id, 'a@example.com' as email\n",
    )
    dbt_project.write_models_yml("_tags_view", VIEW_YML)

    dbt_project.run("run", "--select", VIEW_MODEL)
    dbt_project.run("run", "--select", VIEW_MODEL)

    assert relation_tags(flight_client, dbt_project, VIEW_MODEL, view=True) == {
        "layer": "presentation",
        "lineage": lineage(),
    }
    assert column_tags(flight_client, dbt_project, VIEW_MODEL) == {
        "id": {},
        "email": {"pii": "true"},
    }


@pytest.mark.altertable_integration
def test_incremental_seed_and_snapshot_tags(dbt_project: DbtProject, flight_client: Any) -> None:
    dbt_project.write_project_yml(seed_paths=["seeds"], snapshot_paths=["snapshots"])
    dbt_project.write_model(INC_MODEL, INC_SQL)
    dbt_project.write_models_yml("_tags_inc", INC_YML)
    dbt_project.write_seed(SEED, "id,email\n1,a@example.com\n")
    (dbt_project.seeds_dir / "_tags_seed.yml").write_text(SEED_YML, encoding="utf-8")
    dbt_project.write_snapshot(SNAPSHOT, SNAPSHOT_SQL)

    dbt_project.run("run", "--select", INC_MODEL)
    dbt_project.run("run", "--select", INC_MODEL)
    dbt_project.run("seed", "--select", SEED)
    dbt_project.run("snapshot", "--select", SNAPSHOT)
    dbt_project.run("snapshot", "--select", SNAPSHOT)

    assert relation_tags(flight_client, dbt_project, INC_MODEL) == {
        "layer": "marts",
        "lineage": lineage(),
    }
    assert column_tags(flight_client, dbt_project, INC_MODEL)["email"] == {"pii": "true"}
    rows = flight_client.query(f"select count(*) as c from {dbt_project.qualify(INC_MODEL)}")
    assert rows.read_all().to_pylist() == [{"c": 2}]
    assert relation_tags(flight_client, dbt_project, SEED) == {
        "source": "csv",
        "lineage": lineage(),
    }
    assert column_tags(flight_client, dbt_project, SEED)["email"] == {"pii": "true"}
    snapshot_tags = relation_tags(flight_client, dbt_project, SNAPSHOT)
    assert snapshot_tags["layer"] == "history"
    assert snapshot_tags["lineage"] == lineage(parent(dbt_project, SEED))


@pytest.mark.altertable_integration
def test_tags_outside_ducklake_fail_clearly(dbt_project: DbtProject, scratch_catalog: str) -> None:
    dbt_project.write_project_yml()
    dbt_project.write_model(
        TABLE_MODEL,
        f"{{{{ config(materialized='table', database='{scratch_catalog}', "
        "altertable_tags={'layer': 'core'}) }}\nselect 1 as id\n",
    )

    failed_run = dbt_project.run("run", "--select", TABLE_MODEL, check=False)

    assert failed_run.returncode != 0
    assert (
        f"altertable_tags is only supported in DuckLake catalogs, but {scratch_catalog} is not one"
        in failed_run.stdout
    ), failed_run.stdout


@pytest.mark.altertable_integration
def test_models_outside_ducklake_build_without_lineage(
    dbt_project: DbtProject, scratch_catalog: str
) -> None:
    dbt_project.write_project_yml()
    dbt_project.write_model(
        TABLE_MODEL,
        f"{{{{ config(materialized='table', database='{scratch_catalog}') }}}}\nselect 1 as id\n",
    )

    dbt_project.run("run", "--select", TABLE_MODEL)


@pytest.mark.altertable_integration
def test_model_records_model_and_source_parents_next_to_user_tags(
    dbt_project: DbtProject, flight_client: Any
) -> None:
    flight_client.query(
        f"create table {dbt_project.qualify(SOURCE_IDENTIFIER)} as select 1 as id"
    ).read_all()
    dbt_project.write_project_yml()
    dbt_project.write_models_yml("_tags_sources", SOURCE_YML)
    dbt_project.write_model(
        PARENT_MODEL,
        f"{{{{ config(materialized='table', alias='{PARENT_ALIAS}') }}}}\nselect 1 as id\n",
    )
    dbt_project.write_model(
        CHILD_MODEL,
        "{{ config(materialized='view', altertable_tags={'layer': 'marts'}) }}\n"
        f"select * from {{{{ ref('{PARENT_MODEL}') }}}}\n"
        "union all select * from {{ source('raw', 'events') }}\n",
    )

    dbt_project.run("run")

    child_tags = relation_tags(flight_client, dbt_project, CHILD_MODEL, view=True)
    assert child_tags["layer"] == "marts"
    assert sorted(child_tags["lineage"]["inputs"], key=lambda p: p["table"]) == [
        parent(dbt_project, PARENT_ALIAS),
        parent(dbt_project, SOURCE_IDENTIFIER),
    ]


@pytest.mark.altertable_integration
def test_lineage_tag_name_is_reserved(dbt_project: DbtProject) -> None:
    dbt_project.write_project_yml()
    dbt_project.write_model(
        TABLE_MODEL,
        "{{ config(materialized='table', altertable_tags={'Lineage': 'gold'}) }}\nselect 1 as id\n",
    )

    failed_run = dbt_project.run("run", "--select", TABLE_MODEL, check=False)

    assert failed_run.returncode != 0
    assert "The tag name 'Lineage' is reserved" in failed_run.stdout, failed_run.stdout


@pytest.mark.altertable_integration
def test_relation_tags_must_map_names_to_values(dbt_project: DbtProject) -> None:
    dbt_project.write_project_yml()
    dbt_project.write_model(
        TABLE_MODEL,
        "{{ config(materialized='table', altertable_tags=['pii']) }}\nselect 1 as id\n",
    )

    failed_run = dbt_project.run("run", "--select", TABLE_MODEL, check=False)

    assert failed_run.returncode != 0
    assert "altertable_tags must map tag names to values" in failed_run.stdout, failed_run.stdout


@pytest.mark.altertable_integration
def test_parents_follow_ephemeral_models_to_their_relations(
    dbt_project: DbtProject, flight_client: Any
) -> None:
    dbt_project.write_project_yml()
    dbt_project.write_model(PARENT_MODEL, "{{ config(materialized='table') }}\nselect 1 as id\n")
    dbt_project.write_model(VIEW_MODEL, "{{ config(materialized='view') }}\nselect 2 as id\n")
    dbt_project.write_model(
        EPHEMERAL_MODEL,
        "{{ config(materialized='ephemeral') }}\n"
        f"select * from {{{{ ref('{PARENT_MODEL}') }}}}\n"
        f"union all select * from {{{{ ref('{VIEW_MODEL}') }}}}\n",
    )
    dbt_project.write_model(
        CHILD_MODEL,
        "{{ config(materialized='table') }}\n"
        f"select * from {{{{ ref('{EPHEMERAL_MODEL}') }}}}\n"
        f"union all select * from {{{{ ref('{PARENT_MODEL}') }}}}\n",
    )

    dbt_project.run("run")

    assert relation_tags(flight_client, dbt_project, CHILD_MODEL)["lineage"] == lineage(
        parent(dbt_project, PARENT_MODEL), parent(dbt_project, VIEW_MODEL)
    )


LEFT_MODEL = "tags_left"
RIGHT_MODEL = "tags_right"


@pytest.mark.altertable_integration
def test_upstream_lists_a_shared_ancestor_once_after_the_relations_that_list_it(
    dbt_project: DbtProject, flight_client: Any
) -> None:
    dbt_project.write_project_yml()
    dbt_project.write_model(PARENT_MODEL, "{{ config(materialized='table') }}\nselect 1 as id\n")
    for side, materialized in ((LEFT_MODEL, "view"), (RIGHT_MODEL, "table")):
        dbt_project.write_model(
            side,
            f"{{{{ config(materialized='{materialized}') }}}}\n"
            f"select * from {{{{ ref('{PARENT_MODEL}') }}}}\n",
        )
    dbt_project.write_model(
        CHILD_MODEL,
        "{{ config(materialized='table') }}\n"
        f"select * from {{{{ ref('{LEFT_MODEL}') }}}}\n"
        f"union all select * from {{{{ ref('{RIGHT_MODEL}') }}}}\n",
    )

    dbt_project.run("run")

    upstream = relation_tags(flight_client, dbt_project, CHILD_MODEL)["lineage"]["upstream"]
    shared = parent(dbt_project, PARENT_MODEL)
    assert sorted(upstream[:2], key=lambda relation: relation["table"]) == [
        {**parent(dbt_project, LEFT_MODEL), "inputs": [shared]},
        {**parent(dbt_project, RIGHT_MODEL), "inputs": [shared]},
    ]
    assert upstream[2:] == [{**shared, "inputs": []}]


@pytest.mark.altertable_integration
def test_upstream_ends_at_a_source_that_names_the_relation_itself(
    dbt_project: DbtProject, flight_client: Any
) -> None:
    flight_client.query(
        f"create table {dbt_project.qualify(SOURCE_IDENTIFIER)} as select 1 as id"
    ).read_all()
    dbt_project.write_project_yml()
    dbt_project.write_models_yml("_tags_sources", SOURCE_YML)
    dbt_project.write_model(
        PARENT_MODEL,
        "{{ config(materialized='table') }}\nselect * from {{ source('raw', 'events') }}\n",
    )
    dbt_project.write_model(
        CHILD_MODEL,
        f"{{{{ config(materialized='table', alias='{SOURCE_IDENTIFIER}') }}}}\n"
        f"select * from {{{{ ref('{PARENT_MODEL}') }}}}\n",
    )

    dbt_project.run("run")

    assert relation_tags(flight_client, dbt_project, SOURCE_IDENTIFIER)["lineage"]["upstream"] == [
        {**parent(dbt_project, PARENT_MODEL), "inputs": [parent(dbt_project, SOURCE_IDENTIFIER)]}
    ]


@pytest.fixture
def state_schema(dbt_project: DbtProject, flight_client: Any) -> Iterator[None]:
    """Drops the schema that `+schema: state` builds into."""
    try:
        yield
    finally:
        schema = quoted_ident(dbt_project.db, f"{dbt_project.schema}_state")
        flight_client.query(f"drop schema if exists {schema} cascade").read_all()


@pytest.mark.altertable_integration
@pytest.mark.usefixtures("state_schema")
@pytest.mark.parametrize(
    ("command", "view"), [(("run", "--defer"), False), (("clone",), True)], ids=["defer", "clone"]
)
def test_defer_and_clone_record_no_lineage(
    dbt_project: DbtProject, flight_client: Any, command: tuple[str, ...], view: bool
) -> None:
    dbt_project.write_project_yml(models={"+schema": "state"})
    dbt_project.write_model(PARENT_MODEL, "{{ config(materialized='table') }}\nselect 1 as id\n")
    dbt_project.write_model(
        CHILD_MODEL,
        "{{ config(materialized='table', altertable_tags={'layer': 'marts'}) }}\n"
        f"select * from {{{{ ref('{PARENT_MODEL}') }}}}\n",
    )
    dbt_project.run("run")
    state = dbt_project.base / "state"
    state.mkdir()
    shutil.copy(dbt_project.base / "target" / "manifest.json", state)
    dbt_project.write_project_yml()

    dbt_project.run(*command, "--select", CHILD_MODEL, "--state", str(state))

    assert relation_tags(flight_client, dbt_project, CHILD_MODEL, view=view) == {"layer": "marts"}
