from __future__ import annotations

import json
from typing import Any

import pytest

from tests.integration._helpers import DbtProject, quoted_ident

MODEL = "integ_catalog_model"

SCHEMA_YML = f"""\
version: 2
models:
  - name: {MODEL}
    columns:
      - name: id
        tests:
          - not_null
          - unique
      - name: status
        tests:
          - not_null
"""


@pytest.mark.altertable_integration
def test_docs_generate_catalog_and_schema_tests(dbt_project: DbtProject) -> None:
    dbt_project.write_project_yml(models={"+materialized": "table"})
    dbt_project.write_model(
        MODEL, "{{ config(materialized='table') }}\nselect 1 as id, 'ok' as status\n"
    )
    dbt_project.write_models_yml("_schema", SCHEMA_YML)

    dbt_project.run("run", "--select", MODEL)
    dbt_project.run("test", "--select", MODEL)
    dbt_project.run("docs", "generate")

    catalog_path = dbt_project.base / "target" / "catalog.json"
    assert catalog_path.is_file(), "dbt docs generate should write target/catalog.json"
    catalog = json.loads(catalog_path.read_text(encoding="utf-8"))
    nodes = catalog.get("nodes") or {}
    key = f"model.{dbt_project.name}.{MODEL}"
    assert key in nodes, f"Expected catalog node {key}, got keys sample: {list(nodes)[:5]}"
    entry = nodes[key]
    assert entry.get("metadata", {}).get("type") == "BASE TABLE"
    cols = entry.get("columns") or {}
    assert "id" in cols and "status" in cols


@pytest.mark.altertable_integration
def test_docs_generate_catalog_spans_catalogs(
    dbt_project: DbtProject,
    flight_client: Any,
    scratch_catalog: str,
) -> None:
    """Each relation is described from its own catalog, even when another catalog
    holds a relation with the same schema and name."""
    dbt_project.write_project_yml(models={"+materialized": "table"})
    dbt_project.write_model(MODEL, "select 1 as id\n")
    dbt_project.write_model(
        "integ_other_catalog_model",
        f"{{{{ config(database='{scratch_catalog}') }}}}\nselect 'x' as other_col\n",
    )
    flight_client.query(
        f"create table {quoted_ident(scratch_catalog, dbt_project.schema, MODEL)} (shadow int)"
    ).read_all()

    dbt_project.run("run")
    dbt_project.run("docs", "generate")

    nodes = json.loads((dbt_project.base / "target" / "catalog.json").read_text())["nodes"]
    default_node = nodes[f"model.{dbt_project.name}.{MODEL}"]
    other_node = nodes[f"model.{dbt_project.name}.integ_other_catalog_model"]
    assert default_node["metadata"]["database"] == dbt_project.db
    assert list(default_node["columns"]) == ["id"]
    assert other_node["metadata"]["database"] == scratch_catalog
    assert list(other_node["columns"]) == ["other_col"]
