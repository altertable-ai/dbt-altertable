import os
import sys
import threading
import traceback
from collections.abc import Mapping
from dataclasses import dataclass, field
from functools import cached_property
from types import ModuleType
from typing import Any, ClassVar

import pyarrow as pa
from dbt.adapters.base import available
from dbt.adapters.base.impl import AdapterConfig, ConstraintSupport
from dbt.adapters.contracts.connection import AdapterResponse
from dbt.adapters.duckdb.constants import DUCKLAKE_ALTER_RENAME_FIX_VERSION
from dbt.adapters.duckdb.environments import _ensure_event_loop
from dbt.adapters.events.logging import AdapterLogger
from dbt.adapters.sql import SQLAdapter
from dbt_common.contracts.config.base import MergeBehavior
from dbt_common.contracts.constraints import (
    ColumnLevelConstraint,
    ConstraintType,
    ModelLevelConstraint,
)
from dbt_common.exceptions import CompilationError, DbtDatabaseError, DbtRuntimeError
from packaging.version import Version

from dbt.adapters.altertable.connections import AltertableConnectionManager
from dbt.adapters.altertable.relation import AltertableRelation

logger = AdapterLogger("Altertable")


def to_arrow(df: Any) -> pa.Table:
    """Convert a model result to plain Arrow columns that ingest can split by size.

    pyarrow cannot size Polars view columns, and a dictionary slice counts its whole
    dictionary, so neither may reach ingest. The pandas index is dropped, as in dbt-duckdb.
    """
    pandas = sys.modules.get("pandas")
    polars = sys.modules.get("polars")
    if polars is not None and isinstance(df, getattr(polars, "LazyFrame", ())):
        df = df.collect()
    if isinstance(df, getattr(pandas, "DataFrame", ())):
        table = pa.Table.from_pandas(df, preserve_index=False)
    elif polars is not None and isinstance(df, getattr(polars, "DataFrame", ())):
        table = df.to_arrow(compat_level=polars.CompatLevel.oldest())
    else:
        table = pa.table(df)
    fields = [
        f.with_type(f.type.value_type) if pa.types.is_dictionary(f.type) else f
        for f in table.schema
    ]
    return table.cast(pa.schema(fields))


@dataclass
class AltertableConfig(AdapterConfig):
    altertable_tags: dict[str, str | bool | int | float] | None = field(
        default=None, metadata=MergeBehavior.Update.meta()
    )


def _tag_value(name: str, value: Any) -> str:
    """Tags are stored as strings: YAML booleans become 'true' or 'false', numbers their digits."""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, str | int | float):
        return str(value)
    raise CompilationError(
        f"The value of the tag {name!r} must be a string, a boolean or a number, "
        f"got {type(value).__name__}."
    )


def _relation(node: Mapping[str, Any]) -> dict[str, str]:
    table = node["identifier"] if node["resource_type"] == "source" else node["alias"]
    return {
        "kind": "relation",
        "catalog": node["database"],
        "schema": node["schema"],
        "table": table,
    }


def _lineage_index(
    graph: Mapping[str, Mapping[str, Any]],
) -> dict[str, tuple[dict[str, str], list[str] | None]]:
    """Each relation of the graph and the unique ids of its parents, or None for a source since
    dbt does not know its parents. An ephemeral parent is replaced by the relations it reads."""
    nodes = {
        unique_id: node
        for resources in (graph["nodes"], graph["sources"])
        for unique_id, node in resources.items()
        if node["resource_type"] in ("model", "seed", "snapshot", "source")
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
                    parent["resource_type"] == "model"
                    and parent["config"]["materialized"] == "ephemeral"
                ):
                    ids += parents_of(parent_id)
                else:
                    ids.append(parent_id)
            parent_ids[unique_id] = list(dict.fromkeys(ids))
        return parent_ids[unique_id]

    return {
        unique_id: (
            _relation(node),
            None if node["resource_type"] == "source" else parents_of(unique_id),
        )
        for unique_id, node in nodes.items()
    }


class AltertableAdapter(SQLAdapter):
    ConnectionManager = AltertableConnectionManager
    Relation = AltertableRelation
    AdapterSpecificConfigs = AltertableConfig

    CONSTRAINT_SUPPORT = {
        ConstraintType.check: ConstraintSupport.NOT_SUPPORTED,
        ConstraintType.not_null: ConstraintSupport.ENFORCED,
        ConstraintType.unique: ConstraintSupport.NOT_SUPPORTED,
        ConstraintType.primary_key: ConstraintSupport.NOT_SUPPORTED,
        ConstraintType.foreign_key: ConstraintSupport.NOT_SUPPORTED,
    }

    _warned_messages: ClassVar[set[str]] = set()
    _warned_lock: ClassVar[threading.Lock] = threading.Lock()
    _indexed_graph: tuple[Any, dict[str, tuple[dict[str, str], list[str] | None]]] = (None, {})

    def valid_incremental_strategies(self) -> list[str]:
        return ["append", "delete+insert", "merge", "microbatch"]

    @classmethod
    def date_function(cls) -> str:
        return "now()"

    @classmethod
    def process_parsed_constraint(
        cls,
        parsed_constraint: ColumnLevelConstraint | ModelLevelConstraint,
        render_func,
    ) -> str | None:
        if (
            parsed_constraint.type != ConstraintType.custom
            and cls.CONSTRAINT_SUPPORT[parsed_constraint.type] == ConstraintSupport.NOT_SUPPORTED
        ):
            raise CompilationError(
                f"{parsed_constraint.type.value} constraints are not supported on Altertable."
            )
        return super().process_parsed_constraint(parsed_constraint, render_func)

    def expand_column_types(self, goal, current) -> None:
        # DuckDB ignores VARCHAR(n) length, so string columns never need widening.
        return

    @available
    def get_seed_file_path(self, model) -> str:
        return os.path.join(model["root_path"], model["original_file_path"])

    def submit_python_job(self, parsed_model: dict, compiled_code: str) -> AdapterResponse:
        """Run the model in the dbt process, inside the transaction its result is written in."""
        connection = self.connections.get_thread_connection()
        module = ModuleType(parsed_model["alias"])

        def load_df(relation: str) -> pa.Table:
            _, cursor = self.connections.add_select_query(f"select * from {relation}")
            return cursor.table

        _ensure_event_loop()
        if not connection.transaction_open:
            self.connections.begin()
        try:
            code = compile(compiled_code, parsed_model["original_file_path"], "exec")
            exec(code, module.__dict__)
            df = module.model(module.dbtObj(load_df), connection.handle)
            module.materialize(to_arrow(df), connection.handle)
        except Exception as e:
            raise DbtRuntimeError(
                f"Python model failed:\n{''.join(traceback.format_exception(e))}"
            ) from e
        return AdapterResponse(_message="OK")

    @available.parse(lambda relation: False)
    def is_ducklake(self, relation: AltertableRelation | None) -> bool:
        if relation is None or not relation.database:
            return False

        connection = self.connections.get_thread_connection().handle
        if connection.ducklake_catalog_names is None:
            _, cursor = self.connections.add_select_query(
                "select lower(database_name) from duckdb_databases() where type = 'ducklake'"
            )
            connection.ducklake_catalog_names = {row[0] for row in cursor.fetchall()}
        return relation.database.lower() in connection.ducklake_catalog_names

    @available.parse(lambda relation: False)
    def use_ducklake_table_workarounds(self, relation: AltertableRelation | None) -> bool:
        return self.is_ducklake(relation) and self.server_duckdb_version < Version(
            DUCKLAKE_ALTER_RENAME_FIX_VERSION
        )

    @available
    def is_motherduck(self) -> bool:
        return False

    @available
    def disable_transactions(self) -> bool:
        return False

    @available
    def parse_index(self, raw_index: Any) -> None:
        raise CompilationError(
            "Indexes are not supported on Altertable. Remove the `indexes` config from this model."
        )

    @available
    def render_tag_assignments(self, tags: Any) -> str:
        """The `"name" = 'value', ...` list of a SET TAG statement."""
        if not isinstance(tags, dict):
            raise CompilationError(
                f"altertable_tags must map tag names to values, got {type(tags).__name__}."
            )
        assignments = []
        seen: dict[str, str] = {}
        for name, value in tags.items():
            if not isinstance(name, str) or not name:
                raise CompilationError(f"Tag names must be non-empty strings, got {name!r}.")
            if name.lower() == "comment":
                raise CompilationError(
                    f"The tag name {name!r} is reserved for comments: use the description instead."
                )
            if name.lower() in seen:
                raise CompilationError(
                    f"The tags {seen[name.lower()]!r} and {name!r} differ only by case."
                )
            seen[name.lower()] = name
            quoted_name = name.replace('"', '""')
            quoted_value = _tag_value(name, value).replace("'", "''")
            assignments.append(f"\"{quoted_name}\" = '{quoted_value}'")
        return ", ".join(assignments)

    @available
    def lineage(self, unique_id: str, graph: Mapping[str, Mapping[str, Any]]) -> dict[str, Any]:
        """The lineage tag of a node: its parents as inputs, and its ancestors once each, nearest
        first, with their own inputs except sources. The node's relation is seen from the start, so
        a source that names it ends the walk."""
        # Indexed once per manifest. Threads that race each build an equal index.
        indexed_graph, index = self._indexed_graph
        if indexed_graph is not graph:
            index = _lineage_index(graph)
            self._indexed_graph = (graph, index)
        queue = [unique_id]
        seen = {tuple(index[unique_id][0].values())}
        relations = []
        for node_id in queue:  # appended to while read, so breadth first
            relation, parent_ids = index[node_id]
            if parent_ids is None:
                relations.append(relation)
                continue
            inputs = []
            for parent_id in parent_ids:
                parent = index[parent_id][0]
                if parent not in inputs:
                    inputs.append(parent)
                if tuple(parent.values()) not in seen:
                    seen.add(tuple(parent.values()))
                    queue.append(parent_id)
            relations.append({**relation, "inputs": inputs})
        return {
            "producer": "https://github.com/altertable-ai/dbt-altertable",
            "inputs": relations[0]["inputs"],
            "ancestors": relations[1:],
        }

    @available
    def warn_once(self, msg: str) -> None:
        with self._warned_lock:
            if msg in self._warned_messages:
                return
            self._warned_messages.add(msg)
        logger.warning(msg)

    @available
    def batch_id_for_model(self, model: Any) -> str:
        # Required by dbt-duckdb; only MotherDuck uses the batch suffix.
        return ""

    @available
    def catalog_supports_foreign_keys(self, database: str) -> bool:
        # Required by dbt-duckdb >= 1.11.1; foreign key constraints are rejected at parse time.
        return False

    @cached_property
    def server_duckdb_version(self) -> Version:
        _, cursor = self.connections.add_select_query("select version()")
        row = cursor.fetchone()
        if not row or not row[0]:
            raise DbtDatabaseError("Unable to determine the Altertable DuckDB version")
        return Version(str(row[0]).lstrip("v"))
