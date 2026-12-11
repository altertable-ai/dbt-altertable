from collections import deque
from collections.abc import Mapping
from dataclasses import dataclass
from string import ascii_lowercase, ascii_uppercase
from typing import Any

from dbt.node_types import REFABLE_NODE_TYPES, NodeType

Graph = Mapping[str, Mapping[str, Mapping[str, Any]]]
RELATION_TYPES = (*REFABLE_NODE_TYPES, NodeType.Source)
ASCII_LOWER = str.maketrans(ascii_uppercase, ascii_lowercase)


@dataclass(frozen=True)
class Relation:
    catalog: str | None
    schema: str
    table: str

    def as_input(self) -> dict[str, str | None]:
        return {
            "kind": "relation",
            "catalog": self.catalog,
            "schema": self.schema,
            "table": self.table,
        }


@dataclass(frozen=True)
class LineageNode:
    relation: Relation
    parent_ids: list[str] | None  # dbt does not know a source's parents.


class LineageIndex:
    def __init__(self, graph: Graph) -> None:
        self.graph = graph
        nodes = {
            unique_id: node
            for resources in (graph["nodes"], graph["sources"])
            for unique_id, node in resources.items()
            if node["resource_type"] in RELATION_TYPES
        }
        parent_ids: dict[str, list[str]] = {}

        def parents_of(unique_id: str) -> list[str]:
            if unique_id not in parent_ids:
                ids = []
                for parent_id in nodes[unique_id]["depends_on"].get("nodes", []):
                    parent = nodes.get(parent_id)
                    if parent is None:
                        continue
                    if (
                        parent["resource_type"] == NodeType.Model
                        and parent["config"]["materialized"] == "ephemeral"
                    ):
                        ids.extend(parents_of(parent_id))
                    else:
                        ids.append(parent_id)
                parent_ids[unique_id] = list(dict.fromkeys(ids))
            return parent_ids[unique_id]

        self.nodes: dict[str, LineageNode] = {}
        relations = {}
        for unique_id, node in nodes.items():
            is_source = node["resource_type"] == NodeType.Source
            table = node["identifier"] if is_source else node["alias"]
            path = (node["database"], node["schema"], table)
            # DuckDB compares identifiers using ASCII case folding and preserves their spelling.
            key = tuple(part.translate(ASCII_LOWER) if part is not None else None for part in path)
            relation = relations.setdefault(key, Relation(*path))
            self.nodes[unique_id] = LineageNode(
                relation, None if is_source else parents_of(unique_id)
            )

    def tag_for(self, unique_id: str) -> dict[str, Any]:
        queue = deque([unique_id])
        seen_ids = {unique_id}
        relations: dict[Relation, dict[str, Any]] = {}
        while queue:
            node = self.nodes[queue.popleft()]
            if node.parent_ids is None:
                relations.setdefault(node.relation, node.relation.as_input())
                continue
            inputs = {}
            for parent_id in node.parent_ids:
                parent = self.nodes[parent_id].relation
                inputs[parent] = None
                if parent_id not in seen_ids:
                    seen_ids.add(parent_id)
                    queue.append(parent_id)
            relations[node.relation] = {
                **node.relation.as_input(),
                "inputs": [relation.as_input() for relation in inputs],
            }
        root = relations.pop(self.nodes[unique_id].relation)
        return {
            "producer": "https://github.com/altertable-ai/dbt-altertable",
            "inputs": root["inputs"],
            "ancestors": list(relations.values()),
        }
