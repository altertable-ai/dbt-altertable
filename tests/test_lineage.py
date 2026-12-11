from typing import Any

from dbt.adapters.altertable.impl import AltertableAdapter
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
            "model.shop.left": _model("left", "source.shop.marts.stg_orders"),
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


def test_lineage_drops_a_parent_removed_in_the_next_manifest() -> None:
    adapter = AltertableAdapter.__new__(AltertableAdapter)
    graph_with_parent = {
        "sources": {},
        "nodes": {
            "model.child": _model("child", "model.parent"),
            "model.parent": _model("parent"),
        },
    }
    graph_without_parent = {"sources": {}, "nodes": {"model.child": _model("child")}}

    assert adapter.lineage("model.child", graph_with_parent)["inputs"] == [
        _relation("marts", "parent")
    ]
    assert adapter.lineage("model.child", graph_without_parent)["inputs"] == []
