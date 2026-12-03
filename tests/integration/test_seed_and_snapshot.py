from __future__ import annotations

from typing import Any

import pytest

from tests.integration._helpers import DbtProject, count_in_catalog, quoted_ident

SEED_NAME = "integ_seed_rows"
SNAP_NAME = "integ_snap_capture"

SNAPSHOT_SQL = f"""\
{{% snapshot {SNAP_NAME} %}}
{{{{
  config(
    unique_key='id',
    strategy='check',
    check_cols='all',
  )
}}}}
select * from {{{{ ref('{SEED_NAME}') }}}}
{{% endsnapshot %}}
"""


@pytest.mark.altertable_integration
def test_seed_fast_false_and_check_strategy_snapshot(
    dbt_project: DbtProject,
    flight_client: Any,
) -> None:
    dbt_project.write_seed(SEED_NAME, "id,label\n1,alpha\n2,beta\n")
    dbt_project.write_snapshot("integ_snapshot", SNAPSHOT_SQL)
    dbt_project.write_project_yml(
        seed_paths=["seeds"],
        snapshot_paths=["snapshots"],
        seeds={"+fast": False},
    )

    dbt_project.run("seed", "--select", SEED_NAME)
    dbt_project.run("snapshot")

    db, schema = dbt_project.db, dbt_project.schema
    assert (
        count_in_catalog(flight_client, kind="table", database=db, schema=schema, name=SEED_NAME)
        >= 1
    )
    assert (
        count_in_catalog(flight_client, kind="table", database=db, schema=schema, name=SNAP_NAME)
        >= 1
    )

    dbt_project.write_seed(SEED_NAME, "id,label\n1,alpha_v2\n2,beta\n3,gamma\n")
    dbt_project.run("seed", "--select", SEED_NAME)
    dbt_project.run("snapshot")

    rows = (
        flight_client.query(
            f"select id, label, dbt_valid_to is null as is_current "
            f"from {dbt_project.qualify(SNAP_NAME)} order by id, dbt_valid_from"
        )
        .read_all()
        .to_pylist()
    )
    assert rows == [
        {"id": 1, "label": "alpha", "is_current": False},
        {"id": 1, "label": "alpha_v2", "is_current": True},
        {"id": 2, "label": "beta", "is_current": True},
        {"id": 3, "label": "gamma", "is_current": True},
    ]


@pytest.mark.altertable_integration
def test_snapshot_into_a_catalog_other_than_the_session_default(
    dbt_project: DbtProject,
    flight_client: Any,
    scratch_catalog: str,
) -> None:
    """A transaction may write to only one attached catalog besides ``temp``, so the
    snapshot staging table must not land in the session's default catalog when the
    target lives elsewhere."""
    dbt_project.write_seed(SEED_NAME, "id,label\n1,alpha\n")
    dbt_project.write_snapshot(
        "integ_snapshot",
        f"{{% snapshot {SNAP_NAME} %}}\n"
        f"{{{{ config(database='{scratch_catalog}', unique_key='id', "
        "strategy='check', check_cols='all') }}\n"
        f"select * from {{{{ ref('{SEED_NAME}') }}}}\n"
        "{% endsnapshot %}\n",
    )
    dbt_project.write_project_yml(seed_paths=["seeds"], snapshot_paths=["snapshots"])

    dbt_project.run("seed", "--select", SEED_NAME)
    dbt_project.run("snapshot")
    dbt_project.write_seed(SEED_NAME, "id,label\n1,alpha_v2\n")
    dbt_project.run("seed", "--select", SEED_NAME)
    dbt_project.run("snapshot")

    rows = (
        flight_client.query(
            f"select label, dbt_valid_to is null as is_current "
            f"from {quoted_ident(scratch_catalog, dbt_project.schema, SNAP_NAME)} "
            f"order by dbt_valid_from"
        )
        .read_all()
        .to_pylist()
    )
    assert rows == [
        {"label": "alpha", "is_current": False},
        {"label": "alpha_v2", "is_current": True},
    ]
