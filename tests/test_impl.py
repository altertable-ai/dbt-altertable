from __future__ import annotations

import os
import sys
from types import ModuleType
from typing import Any
from unittest.mock import MagicMock

import pandas as pd
import polars as pl
import pyarrow as pa
import pytest
from dbt.context.providers import ParseDatabaseWrapper
from dbt_common.contracts.constraints import ColumnLevelConstraint, ConstraintType
from dbt_common.exceptions import CompilationError
from packaging.version import Version

from dbt.adapters.altertable import impl
from dbt.adapters.altertable.connections import AltertableConnection
from dbt.adapters.altertable.impl import AltertableAdapter, to_arrow
from dbt.adapters.altertable.relation import AltertableRelation

STRATEGIES = ["append", "delete+insert", "merge", "microbatch"]


def _adapter() -> AltertableAdapter:
    return AltertableAdapter.__new__(AltertableAdapter)


def test_get_seed_file_path_returns_root_joined_with_original_file_path() -> None:
    adapter = _adapter()
    seed_node = {
        "root_path": "/projects/altertable_dbt",
        "original_file_path": "seeds/lookup.csv",
    }
    expected_path = os.path.join("/projects/altertable_dbt", "seeds/lookup.csv")

    resolved_path = adapter.get_seed_file_path(seed_node)

    assert resolved_path == expected_path


def test_valid_incremental_strategies_includes_merge_and_microbatch() -> None:
    assert _adapter().valid_incremental_strategies() == STRATEGIES


def test_valid_incremental_strategies_survives_dbt_appending_default() -> None:
    adapter = _adapter()

    adapter.valid_incremental_strategies().append("default")

    assert adapter.valid_incremental_strategies() == STRATEGIES


def test_adapter_is_never_motherduck_and_keeps_transactions_enabled() -> None:
    adapter = _adapter()

    assert adapter.is_motherduck() is False
    assert adapter.disable_transactions() is False


def test_no_catalog_supports_foreign_keys() -> None:
    assert _adapter().catalog_supports_foreign_keys("memory") is False


def test_expand_target_column_types_does_not_query() -> None:
    adapter = _adapter()
    adapter.get_columns_in_relation = MagicMock()
    staging = AltertableRelation.create(identifier="orders__tmp")
    target = AltertableRelation.create(identifier="orders")

    adapter.expand_target_column_types(from_relation=staging, to_relation=target)

    adapter.get_columns_in_relation.assert_not_called()


def test_ducklake_catalog_names_are_loaded_once_per_connection() -> None:
    adapter = _adapter()
    adapter.connections = MagicMock()
    thread_connection = adapter.connections.get_thread_connection.return_value
    first_connection = AltertableConnection(MagicMock())
    thread_connection.handle = first_connection
    cursor = MagicMock()
    cursor.fetchall.return_value = [("customer's catalog",)]
    adapter.connections.add_select_query.return_value = (None, cursor)
    relation = AltertableRelation.create(database="Customer's Catalog", schema="main")

    assert adapter.is_ducklake(relation) is True
    assert adapter.is_ducklake(relation) is True
    assert adapter.is_ducklake(AltertableRelation.create(database="other")) is False
    assert adapter.connections.add_select_query.call_count == 1

    thread_connection.handle = AltertableConnection(MagicMock())
    cursor.fetchall.return_value = []

    assert adapter.is_ducklake(relation) is False
    assert adapter.is_ducklake(relation) is False
    assert adapter.connections.add_select_query.call_count == 2

    thread_connection.handle = first_connection
    assert adapter.is_ducklake(relation) is True
    assert adapter.connections.add_select_query.call_count == 2


def test_failed_catalog_lookup_is_not_cached() -> None:
    adapter = _adapter()
    adapter.connections = MagicMock()
    connection = AltertableConnection(MagicMock())
    adapter.connections.get_thread_connection.return_value.handle = connection
    cursor = MagicMock()
    cursor.fetchall.return_value = [("reporting",)]
    adapter.connections.add_select_query.side_effect = [
        RuntimeError("metadata unavailable"),
        (None, cursor),
    ]
    relation = AltertableRelation.create(database="reporting")

    with pytest.raises(RuntimeError, match="metadata unavailable"):
        adapter.is_ducklake(relation)

    assert connection.ducklake_catalog_names is None
    assert adapter.is_ducklake(relation) is True
    assert adapter.connections.add_select_query.call_count == 2


@pytest.mark.parametrize("relation", [None, AltertableRelation.create(identifier="temporary")])
def test_is_ducklake_without_a_catalog_does_not_query(relation) -> None:
    adapter = _adapter()
    adapter.connections = MagicMock()

    assert adapter.is_ducklake(relation) is False
    assert adapter.connections.mock_calls == []


def test_catalog_checks_do_not_query_during_parsing() -> None:
    adapter = _adapter()
    adapter.config = MagicMock()
    adapter.connections = MagicMock()
    wrapper = ParseDatabaseWrapper(adapter, MagicMock())
    relation = AltertableRelation.create(database="reporting")

    assert wrapper.is_ducklake(relation) is False
    assert wrapper.use_ducklake_table_workarounds(relation) is False
    assert adapter.connections.mock_calls == []


@pytest.mark.parametrize(
    ("server_version", "catalog_type", "expected"),
    [("1.5.2", "ducklake", True), ("1.5.3", "ducklake", False), ("1.5.2", "bigquery", False)],
)
def test_table_workarounds_follow_catalog_type_and_server_version(
    server_version: str, catalog_type: str, expected: bool
) -> None:
    adapter = _adapter()
    adapter.__dict__["server_duckdb_version"] = Version(server_version)
    adapter.connections = MagicMock()
    connection = AltertableConnection(MagicMock())
    connection.ducklake_catalog_names = {"reporting"} if catalog_type == "ducklake" else set()
    adapter.connections.get_thread_connection.return_value.handle = connection
    relation = AltertableRelation.create(database="reporting")

    assert adapter.use_ducklake_table_workarounds(relation) is expected


def test_server_duckdb_version_reads_select_version() -> None:
    adapter = _adapter()
    cursor = MagicMock()
    cursor.fetchone.return_value = ("v1.5.2",)
    adapter.connections = MagicMock()
    adapter.connections.add_select_query.return_value = (None, cursor)

    assert adapter.server_duckdb_version == Version("1.5.2")
    adapter.connections.add_select_query.assert_called_once_with("select version()")


def test_parse_index_raises_because_indexes_are_unsupported() -> None:
    with pytest.raises(CompilationError, match="Indexes are not supported"):
        _adapter().parse_index({"columns": ["id"]})


def test_render_tag_assignments_quotes_names_and_values() -> None:
    tags = {
        "pii": True,
        "reviewed": False,
        "governance.tags.owner": "o'brien",
        'odd"name': 3,
        "ratio": 0.5,
        "empty": "",
    }

    assert _adapter().render_tag_assignments(tags) == (
        "\"pii\" = 'true', \"reviewed\" = 'false', \"governance.tags.owner\" = 'o''brien', "
        '"odd""name" = \'3\', "ratio" = \'0.5\', "empty" = \'\''
    )


@pytest.mark.parametrize(
    ("tags", "message"),
    [
        (["pii"], "altertable_tags must map tag names to values"),
        ({1: "x"}, "Tag names must be non-empty strings"),
        ({"": "x"}, "Tag names must be non-empty strings"),
        ({"Comment": "x"}, "The tag name 'Comment' is reserved for comments"),
        ({"pii": "true", "PII": "false"}, "The tags 'pii' and 'PII' differ only by case"),
        (
            {"owner": None},
            "The value of the tag 'owner' must be a string, a boolean or a number, got NoneType",
        ),
        ({"pii": ["a", "b"]}, "The value of the tag 'pii' must be .*, got list"),
        ({"pii": {"a": "b"}}, "The value of the tag 'pii' must be .*, got dict"),
    ],
)
def test_render_tag_assignments_rejects_invalid_tags(tags: object, message: str) -> None:
    with pytest.raises(CompilationError, match=message):
        _adapter().render_tag_assignments(tags)


def _model(alias: str, *parent_ids: str, materialized: str = "table") -> dict[str, Any]:
    return {
        "resource_type": "model",
        "database": "lake",
        "schema": "marts",
        "alias": alias,
        "config": {"materialized": materialized},
        "depends_on": {"nodes": list(parent_ids)},
    }


def _source(schema: str, identifier: str) -> dict[str, Any]:
    return {
        "resource_type": "source",
        "database": "lake",
        "schema": schema,
        "identifier": identifier,
    }


def _relation(schema: str, table: str) -> dict[str, str]:
    return {"kind": "relation", "catalog": "lake", "schema": schema, "table": table}


def test_lineage_lists_each_ancestor_once_nearest_first_with_its_own_inputs() -> None:
    graph = {
        "sources": {
            "source.shop.raw.orders": _source("raw", "orders_v2"),
            "source.shop.marts.stg_orders": _source("marts", "stg_orders"),
        },
        "nodes": {
            "model.shop.stg_orders": _model("stg_orders", "source.shop.raw.orders"),
            "model.shop.orders_cte": _model(
                "orders_cte", "model.shop.stg_orders", materialized="ephemeral"
            ),
            "model.shop.left": _model("left", "model.shop.orders_cte"),
            "model.shop.right": _model(
                "right",
                "model.shop.orders_cte",
                "source.shop.marts.stg_orders",
                "function.shop.clean",
            ),
            "model.shop.child": _model("child", "model.shop.left", "model.shop.right"),
        },
    }

    lineage = _adapter().lineage("model.shop.child", graph)

    stg_orders = _relation("marts", "stg_orders")
    assert lineage == {
        "producer": "https://github.com/altertable-ai/dbt-altertable",
        "inputs": [_relation("marts", "left"), _relation("marts", "right")],
        "ancestors": [
            {**_relation("marts", "left"), "inputs": [stg_orders]},
            {**_relation("marts", "right"), "inputs": [stg_orders]},
            {**stg_orders, "inputs": [_relation("raw", "orders_v2")]},
            _relation("raw", "orders_v2"),
        ],
    }


def test_lineage_ends_at_a_source_that_names_the_node_itself() -> None:
    graph = {
        "sources": {"source.shop.raw.child": _source("marts", "child")},
        "nodes": {
            "model.shop.parent": _model("parent", "source.shop.raw.child"),
            "model.shop.child": _model("child", "model.shop.parent"),
        },
    }

    ancestors = _adapter().lineage("model.shop.child", graph)["ancestors"]

    assert ancestors == [{**_relation("marts", "parent"), "inputs": [_relation("marts", "child")]}]


def test_lineage_index_lists_each_parent_once_through_stacked_ephemeral_diamonds() -> None:
    nodes = {"model.shop.base": _model("base")}
    below = ["model.shop.base"]
    for layer in range(3):
        above = [f"model.shop.e{layer}{side}" for side in "ab"]
        for unique_id in above:
            nodes[unique_id] = _model(unique_id, *below, materialized="ephemeral")
        below = above
    nodes["model.shop.mart"] = _model("mart", *below)

    index = impl._lineage_index({"nodes": nodes, "sources": {}})

    assert index["model.shop.mart"][1] == ["model.shop.base"]


def test_lineage_indexes_each_graph_once(monkeypatch: pytest.MonkeyPatch) -> None:
    index = MagicMock(wraps=impl._lineage_index)
    monkeypatch.setattr(impl, "_lineage_index", index)
    adapter = _adapter()
    built = {"sources": {}, "nodes": {"model.shop.child": _model("child", "model.shop.parent")}}
    built["nodes"]["model.shop.parent"] = _model("parent")
    rebuilt = {"sources": {}, "nodes": {"model.shop.child": _model("child")}}

    adapter.lineage("model.shop.child", built)
    adapter.lineage("model.shop.child", built)
    lineage = adapter.lineage("model.shop.child", rebuilt)

    assert index.call_count == 2
    assert lineage["inputs"] == []


def test_warn_once_logs_each_message_once(monkeypatch: pytest.MonkeyPatch) -> None:
    warning = MagicMock()
    monkeypatch.setattr("dbt.adapters.altertable.impl.logger.warning", warning)
    monkeypatch.setattr(AltertableAdapter, "_warned_messages", set())
    adapter = _adapter()

    adapter.warn_once("careful")
    adapter.warn_once("careful")

    warning.assert_called_once_with("careful")


@pytest.mark.parametrize(
    "constraint_type",
    [
        ConstraintType.primary_key,
        ConstraintType.unique,
        ConstraintType.foreign_key,
        ConstraintType.check,
    ],
)
def test_unsupported_constraints_raise(constraint_type: ConstraintType) -> None:
    constraint = ColumnLevelConstraint(type=constraint_type, expression="x > 0")

    with pytest.raises(CompilationError, match="not supported on Altertable"):
        AltertableAdapter.process_parsed_constraint(constraint, lambda c: "rendered")


def test_not_null_and_custom_constraints_render() -> None:
    render = lambda c: c.type.value  # noqa: E731

    assert (
        AltertableAdapter.process_parsed_constraint(
            ColumnLevelConstraint(type=ConstraintType.not_null), render
        )
        == "not_null"
    )
    assert (
        AltertableAdapter.process_parsed_constraint(
            ColumnLevelConstraint(type=ConstraintType.custom, expression="default 1"), render
        )
        == "custom"
    )


def test_to_arrow_drops_the_pandas_index() -> None:
    df = pd.DataFrame({"id": [1, 2]}, index=["a", "b"])

    assert to_arrow(df) == pa.table({"id": [1, 2]})


def test_to_arrow_accepts_arrow_while_another_thread_imports_pandas(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    table = pa.table({"id": [1]})
    monkeypatch.setitem(sys.modules, "pandas", ModuleType("pandas"))

    assert to_arrow(table) == table


def test_to_arrow_decodes_dictionary_columns() -> None:
    table = to_arrow(pa.table({"country": pa.array(["fr", "de"]).dictionary_encode()}))

    assert not pa.types.is_dictionary(table.schema.field("country").type)
    assert table.column("country").to_pylist() == ["fr", "de"]


def test_to_arrow_returns_polars_columns_that_can_be_sized() -> None:
    df = pl.DataFrame(
        {
            "name": ["Alice"],
            "team": pl.Series(["a"], dtype=pl.Categorical),
            "address": [{"city": "Paris"}],
            "tags": [["x"]],
        }
    )

    table = to_arrow(df)

    assert table.to_pylist() == df.to_dicts()
    assert not pa.types.is_dictionary(table.schema.field("team").type)
    assert table.to_batches()[0].slice(0, 1).nbytes > 0
    assert to_arrow(df.lazy()) == table
