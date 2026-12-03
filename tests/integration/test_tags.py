from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import pytest

from tests.integration._helpers import DbtProject, sql_string_literal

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


@pytest.fixture
def object_tags(dbt_project: DbtProject, flight_client: Any) -> Iterator[None]:
    """Skips the test unless the target catalog supports SET TAG (DuckLake object tags)."""
    probe = dbt_project.qualify("tags_probe")
    flight_client.query(f"create table {probe} (id integer)").read_all()
    try:
        flight_client.query(f"alter table {probe} set tag probe = 'x'").read_all()
    except Exception as e:
        pytest.skip(f"The target catalog does not support SET TAG: {e}")
    finally:
        flight_client.query(f"drop table {probe}").read_all()
    yield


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
    return dict(rows[0]["tags"])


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
    dbt_project: DbtProject, flight_client: Any, object_tags: None
) -> None:
    dbt_project.write_project_yml(
        models={
            "+materialized": "table",
            "+altertable_tags": {"owner": "data", "layer": "project"},
        },
    )
    dbt_project.write_model(
        TABLE_MODEL,
        "{{ config(altertable_tags={'layer': 'core'}) }}\n"
        "select 1 as id, 'a@example.com' as \"Email\"\n",
    )
    dbt_project.write_models_yml("_tags_table", TABLE_YML)

    dbt_project.run("run", "--select", TABLE_MODEL)
    rebuild = dbt_project.run("run", "--select", TABLE_MODEL)

    assert relation_tags(flight_client, dbt_project, TABLE_MODEL) == {
        "owner": "data",
        "layer": "core",
    }
    assert column_tags(flight_client, dbt_project, TABLE_MODEL) == {
        "id": {},
        "Email": {"pii": "true"},
    }
    assert "not present in the database: ghost" in rebuild.stdout


@pytest.mark.altertable_integration
def test_view_and_view_column_tags(
    dbt_project: DbtProject, flight_client: Any, object_tags: None
) -> None:
    dbt_project.write_project_yml()
    dbt_project.write_model(
        VIEW_MODEL,
        "{{ config(materialized='view') }}\nselect 1 as id, 'a@example.com' as email\n",
    )
    dbt_project.write_models_yml("_tags_view", VIEW_YML)

    dbt_project.run("run", "--select", VIEW_MODEL)
    dbt_project.run("run", "--select", VIEW_MODEL)

    assert relation_tags(flight_client, dbt_project, VIEW_MODEL, view=True) == {
        "layer": "presentation"
    }
    assert column_tags(flight_client, dbt_project, VIEW_MODEL) == {
        "id": {},
        "email": {"pii": "true"},
    }


@pytest.mark.altertable_integration
def test_incremental_seed_and_snapshot_tags(
    dbt_project: DbtProject, flight_client: Any, object_tags: None
) -> None:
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

    assert relation_tags(flight_client, dbt_project, INC_MODEL) == {"layer": "marts"}
    assert column_tags(flight_client, dbt_project, INC_MODEL)["email"] == {"pii": "true"}
    rows = flight_client.query(f"select count(*) as c from {dbt_project.qualify(INC_MODEL)}")
    assert rows.read_all().to_pylist() == [{"c": 2}]
    assert relation_tags(flight_client, dbt_project, SEED) == {"source": "csv"}
    assert column_tags(flight_client, dbt_project, SEED)["email"] == {"pii": "true"}
    assert relation_tags(flight_client, dbt_project, SNAPSHOT) == {"layer": "history"}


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
