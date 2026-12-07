from __future__ import annotations

from typing import Any

import pytest

from tests.integration._helpers import DbtProject

# dbt_utils is the evaluator's only dependency: pinned too, so no upstream release can break CI.
PACKAGES_YML = """\
packages:
  - package: dbt-labs/dbt_project_evaluator
    version: 1.4.1
  - package: dbt-labs/dbt_utils
    version: 1.4.2
"""

PROPERTIES_YML = """\
version: 2
sources:
  - name: integ_raw
    tables:
      - name: orders
      - name: customers
        description: The only documented source table.
      - name: orders_again
        identifier: orders
models:
  - name: integ_root
    description: The only documented model, and the only one with a tested primary key.
    config:
      access: public
    columns:
      - name: id
        data_tests:
          - unique
          - not_null
exposures:
  - name: integ_dashboard
    type: dashboard
    owner:
      name: integ
    depends_on:
      - ref('integ_root')
"""

MODELS = {
    "integ_root": "select 1 as id\n",
    "integ_two_sources": (
        "select * from {{ source('integ_raw', 'orders') }}"
        " cross join {{ source('integ_raw', 'customers') }}\n"
    ),
    "integ_model_and_source": (
        "select * from {{ ref('integ_root') }} cross join {{ source('integ_raw', 'orders') }}\n"
    ),
}


@pytest.mark.altertable_integration
def test_project_evaluator_flags_the_rules_dbt_recommends(
    dbt_project: DbtProject, flight_client: Any
) -> None:
    dbt_project.write_project_yml()
    (dbt_project.base / "packages.yml").write_text(PACKAGES_YML, encoding="utf-8")
    dbt_project.write_models_yml("integ_properties", PROPERTIES_YML)
    for name, sql in MODELS.items():
        dbt_project.write_model(name, sql)

    dbt_project.run("deps")
    dbt_project.run("build", "--select", "package:dbt_project_evaluator")

    # The rules dbt Catalog recommends to every project, keyed with the column naming the offender:
    # https://docs.getdbt.com/docs/explore/project-recommendations
    expected = {
        ("fct_direct_join_to_source", "child"): {"integ_model_and_source"},
        ("fct_duplicate_sources", "source_db_location"): {f"{dbt_project.db}.integ_raw.orders"},
        ("fct_multiple_sources_joined", "child"): {"integ_two_sources"},
        ("fct_root_models", "child"): {"integ_root"},
        ("fct_source_fanout", "parent"): {"integ_raw.orders"},
        ("fct_unused_sources", "parent"): {"integ_raw.orders_again"},
        ("fct_exposure_parents_materializations", "exposure_name"): {"integ_dashboard"},
        ("fct_missing_primary_key_tests", "resource_name"): {
            "integ_two_sources",
            "integ_model_and_source",
        },
        ("fct_undocumented_models", "resource_name"): {
            "integ_two_sources",
            "integ_model_and_source",
        },
        ("fct_undocumented_sources", "source_name"): {"integ_raw"},
        ("fct_undocumented_source_tables", "resource_name"): {
            "integ_raw.orders",
            "integ_raw.orders_again",
        },
        ("fct_public_models_without_contract", "resource_name"): {"integ_root"},
    }
    flagged = {
        (rule, column): {
            row[column]
            for row in flight_client.query(f"select {column} from {dbt_project.qualify(rule)}")
            .read_all()
            .to_pylist()
        }
        for rule, column in expected
    }
    assert flagged == expected
