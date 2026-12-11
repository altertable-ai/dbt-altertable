from typing import Any
from unittest.mock import MagicMock

import pytest

from dbt.adapters.altertable import impl
from dbt.adapters.altertable.lineage import LineageIndex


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

    lineage = LineageIndex(graph).tag_for("model.shop.child")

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

    ancestors = LineageIndex(graph).tag_for("model.shop.child")["ancestors"]

    assert ancestors == [{**_relation("marts", "parent"), "inputs": [_relation("marts", "child")]}]


def test_source_reached_before_model_preserves_the_models_parents() -> None:
    graph = {
        "sources": {"source.staged": _source("marts", "staged")},
        "nodes": {
            "model.events": _model("events"),
            "model.staged": _model("staged", "model.events"),
            "model.via_staged": _model("via_staged", "model.staged"),
            "model.report": _model("report", "source.staged", "model.via_staged"),
        },
    }

    ancestors = LineageIndex(graph).tag_for("model.report")["ancestors"]

    staged = _relation("marts", "staged")
    events = _relation("marts", "events")
    assert ancestors == [
        {**staged, "inputs": [events]},
        {**_relation("marts", "via_staged"), "inputs": [staged]},
        {**events, "inputs": []},
    ]


def test_relation_identity_folds_only_ascii_case_and_preserves_spelling() -> None:
    graph = {
        "sources": {
            "source.first": _source("Raw", "Évents"),
            "source.same": _source("RAW", "ÉVENTS"),
            "source.other": _source("Raw", "évents"),
        },
        "nodes": {"model.report": _model("report", "source.first", "source.same", "source.other")},
    }

    tag = LineageIndex(graph).tag_for("model.report")

    assert (
        tag["inputs"]
        == tag["ancestors"]
        == [
            _relation("Raw", "Évents"),
            _relation("Raw", "évents"),
        ]
    )


def test_lineage_index_lists_each_parent_once_through_stacked_ephemeral_diamonds() -> None:
    nodes = {"model.shop.base": _model("base")}
    below = ["model.shop.base"]
    for layer in range(3):
        above = [f"model.shop.e{layer}{side}" for side in "ab"]
        for unique_id in above:
            nodes[unique_id] = _model(unique_id, *below, materialized="ephemeral")
        below = above
    nodes["model.shop.mart"] = _model("mart", *below)

    index = LineageIndex({"nodes": nodes, "sources": {}})

    assert index.nodes["model.shop.mart"].parent_ids == ["model.shop.base"]


def test_lineage_indexes_each_graph_once(monkeypatch: pytest.MonkeyPatch) -> None:
    index = MagicMock(wraps=LineageIndex)
    monkeypatch.setattr(impl, "LineageIndex", index)
    adapter = impl.AltertableAdapter.__new__(impl.AltertableAdapter)
    built = {"sources": {}, "nodes": {"model.shop.child": _model("child", "model.shop.parent")}}
    built["nodes"]["model.shop.parent"] = _model("parent")
    rebuilt = {"sources": {}, "nodes": {"model.shop.child": _model("child")}}

    adapter.lineage("model.shop.child", built)
    adapter.lineage("model.shop.child", built)
    lineage = adapter.lineage("model.shop.child", rebuilt)

    assert index.call_count == 2
    assert lineage["inputs"] == []
