from __future__ import annotations

import json
import shutil
from collections.abc import Iterator
from textwrap import dedent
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

DBT_TAGS_YML = f"""\
version: 2

models:
  - name: {TABLE_MODEL}
    config:
      tags: [pii]
    columns:
      - name: email
        config:
          tags: [pii, critical, nightly]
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
    return {
        "producer": "https://github.com/altertable-ai/dbt-altertable",
        "inputs": list(inputs),
        "upstream": [{**relation, "inputs": []} for relation in inputs],
    }


def relation_input(dbt_project: DbtProject, table: str) -> dict[str, str]:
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
def test_column_dbt_tags_listed_at_any_config_level_become_ducklake_tags(
    dbt_project: DbtProject, flight_client: Any
) -> None:
    dbt_project.write_project_yml(
        models={"+materialized": "table", "+altertable_persist_column_tags": ["pii"]},
    )
    dbt_project.write_model(
        TABLE_MODEL,
        "{{ config(altertable_persist_column_tags=['critical']) }}\n"
        "select 1 as id, 'a@example.com' as email\n",
    )
    dbt_project.write_models_yml("_tags_table", DBT_TAGS_YML)

    dbt_project.run("run", "--select", TABLE_MODEL)

    assert relation_tags(flight_client, dbt_project, TABLE_MODEL) == {"lineage": lineage()}
    assert column_tags(flight_client, dbt_project, TABLE_MODEL) == {
        "id": {},
        "email": {"pii": "true", "critical": "true"},
    }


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
    assert snapshot_tags["lineage"] == lineage(relation_input(dbt_project, SEED))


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
def test_models_outside_ducklake_build_without_lineage_or_dbt_tags(
    dbt_project: DbtProject, scratch_catalog: str
) -> None:
    dbt_project.write_project_yml(models={"+altertable_persist_column_tags": ["pii"]})
    dbt_project.write_model(
        TABLE_MODEL,
        f"{{{{ config(materialized='table', database='{scratch_catalog}') }}}}\nselect 1 as id\n",
    )
    dbt_project.write_models_yml(
        "_tags_table",
        dedent(f"""\
            version: 2
            models:
              - name: {TABLE_MODEL}
                columns:
                  - name: id
                    config:
                      tags: [pii]
            """),
    )

    dbt_project.run("run", "--select", TABLE_MODEL)


@pytest.mark.altertable_integration
def test_model_records_model_and_source_inputs_next_to_user_tags(
    dbt_project: DbtProject, flight_client: Any
) -> None:
    flight_client.query(
        f"create table {dbt_project.qualify('tags_source_table')} as select 1 as id"
    ).read_all()
    dbt_project.write_project_yml()
    dbt_project.write_models_yml(
        "_tags_sources",
        dedent("""\
            version: 2
            sources:
              - name: raw
                schema: "{{ target.schema }}"
                tables:
                  - name: events
                    identifier: tags_source_table
            """),
    )
    dbt_project.write_model(
        "tags_parent",
        "{{ config(materialized='table', alias='tags_parent_alias') }}\nselect 1 as id\n",
    )
    dbt_project.write_model(
        "tags_child",
        "{{ config(materialized='view', altertable_tags={'layer': 'marts'}) }}\n"
        "select * from {{ ref('tags_parent') }}\n"
        "union all select * from {{ source('raw', 'events') }}\n",
    )

    dbt_project.run("run")

    child_tags = relation_tags(flight_client, dbt_project, "tags_child", view=True)
    assert child_tags["layer"] == "marts"
    assert sorted(child_tags["lineage"]["inputs"], key=lambda p: p["table"]) == [
        relation_input(dbt_project, "tags_parent_alias"),
        relation_input(dbt_project, "tags_source_table"),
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
def test_lineage_records_the_inputs_of_ephemeral_models(
    dbt_project: DbtProject, flight_client: Any
) -> None:
    dbt_project.write_project_yml()
    dbt_project.write_model("tags_parent", "{{ config(materialized='table') }}\nselect 1 as id\n")
    dbt_project.write_model("tags_view", "{{ config(materialized='view') }}\nselect 2 as id\n")
    dbt_project.write_model(
        "tags_ephemeral",
        "{{ config(materialized='ephemeral') }}\n"
        "select * from {{ ref('tags_parent') }}\n"
        "union all select * from {{ ref('tags_view') }}\n",
    )
    dbt_project.write_model(
        "tags_child",
        "{{ config(materialized='table') }}\n"
        "select * from {{ ref('tags_ephemeral') }}\n"
        "union all select * from {{ ref('tags_parent') }}\n",
    )

    dbt_project.run("run")

    assert relation_tags(flight_client, dbt_project, "tags_child")["lineage"] == lineage(
        relation_input(dbt_project, "tags_parent"), relation_input(dbt_project, "tags_view")
    )


@pytest.fixture
def state_schema(dbt_project: DbtProject, flight_client: Any) -> Iterator[None]:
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
    dbt_project.write_model("tags_parent", "{{ config(materialized='table') }}\nselect 1 as id\n")
    dbt_project.write_model(
        "tags_child",
        "{{ config(materialized='table', altertable_tags={'layer': 'marts'}) }}\n"
        "select * from {{ ref('tags_parent') }}\n",
    )
    dbt_project.run("run")
    state = dbt_project.base / "state"
    state.mkdir()
    shutil.copy(dbt_project.base / "target" / "manifest.json", state)
    dbt_project.write_project_yml()

    dbt_project.run(*command, "--select", "tags_child", "--state", str(state))

    assert relation_tags(flight_client, dbt_project, "tags_child", view=view) == {"layer": "marts"}
