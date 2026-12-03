from __future__ import annotations

import contextlib
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from dbt_common.clients.jinja import get_template
from dbt_common.exceptions import CompilationError
from dbt_common.utils import MACRO_PREFIX

from dbt.adapters.altertable.impl import AltertableAdapter
from dbt.adapters.altertable.relation import AltertableRelation
from dbt.include import altertable

TAGS_SQL = (Path(altertable.PACKAGE_PATH) / "macros" / "tags.sql").read_text(encoding="utf-8")


class MacroReturn(Exception):
    pass


def _return(value: Any = None) -> None:
    raise MacroReturn(value)


def _raise_compiler_error(message: str) -> None:
    raise CompilationError(message)


class StubAdapter:
    """The adapter methods altertable__apply_tags calls. Catalog lookups are recorded."""

    def __init__(self, ducklake: bool, existing_columns: tuple[str, ...]) -> None:
        self.ducklake = ducklake
        self.existing_columns = existing_columns
        self.lookups: list[str] = []
        self.adapter = AltertableAdapter.__new__(AltertableAdapter)

    def is_ducklake(self, relation: AltertableRelation) -> bool:
        self.lookups.append("is_ducklake")
        return self.ducklake

    def get_columns_in_relation(self, relation: AltertableRelation) -> list[SimpleNamespace]:
        self.lookups.append("get_columns_in_relation")
        return [SimpleNamespace(name=name) for name in self.existing_columns]

    def quote(self, identifier: str) -> str:
        return self.adapter.quote(identifier)

    def render_tag_assignments(self, tags: Any) -> str:
        return self.adapter.render_tag_assignments(tags)


def apply_tags(
    relation: AltertableRelation,
    *,
    relation_tags: dict[str, Any] | None = None,
    columns: dict[str, dict[str, Any]] | None = None,
    existing_columns: tuple[str, ...] = ("id", "Email"),
    ducklake: bool = True,
) -> tuple[list[str], list[str], StubAdapter]:
    """Runs altertable__apply_tags, returns the statements it ran, its warnings and the adapter."""
    statements: list[str] = []
    warnings: list[str] = []
    adapter = StubAdapter(ducklake, existing_columns)
    context = {
        "config": {"altertable_tags": relation_tags},
        "adapter": adapter,
        "run_query": statements.append,
        "exceptions": SimpleNamespace(
            raise_compiler_error=_raise_compiler_error, warn=warnings.append
        ),
        "return": _return,
    }
    model = {
        "columns": {
            name: {"name": name, **properties} for name, properties in (columns or {}).items()
        }
    }
    macro = getattr(get_template(TAGS_SQL, context).module, f"{MACRO_PREFIX}altertable__apply_tags")
    with contextlib.suppress(MacroReturn):
        macro(relation, model)
    return statements, warnings, adapter


def _relation(type: str = "table") -> AltertableRelation:
    return AltertableRelation.create(database="lake", schema="main", identifier="users", type=type)


def test_tags_the_relation_and_its_columns_matched_case_insensitively() -> None:
    statements, warnings, _ = apply_tags(
        _relation(),
        relation_tags={"owner": "data", "governance.tags.domain": "core"},
        columns={
            "email": {"altertable_tags": {"pii": True}},
            "id": {"description": "no tags"},
            "ghost": {"altertable_tags": {"pii": True}},
        },
    )

    assert statements == [
        'alter table "lake"."main"."users" set tag "owner" = \'data\', '
        "\"governance.tags.domain\" = 'core'",
        'alter table "lake"."main"."users" alter column "Email" set tag "pii" = \'true\'',
    ]
    assert warnings == [
        'In relation "lake"."main"."users": altertable_tags are set on columns that are '
        "not present in the database: ghost"
    ]


def test_tags_a_view_with_alter_view() -> None:
    statements, _, _ = apply_tags(
        _relation("view"),
        relation_tags={"layer": "presentation"},
        columns={"id": {"altertable_tags": {"key": "x"}}},
    )

    assert statements == [
        'alter view "lake"."main"."users" set tag "layer" = \'presentation\'',
        'alter view "lake"."main"."users" alter column "id" set tag "key" = \'x\'',
    ]


def test_without_tags_nothing_runs() -> None:
    statements, warnings, adapter = apply_tags(
        _relation(), relation_tags={}, columns={"email": {"description": "doc"}}
    )

    assert statements == []
    assert warnings == []
    assert adapter.lookups == []


def test_tags_outside_ducklake_raise() -> None:
    with pytest.raises(CompilationError, match="only supported in DuckLake catalogs, but lake"):
        apply_tags(_relation(), relation_tags={"owner": "data"}, ducklake=False)


def test_tags_on_other_relation_types_raise() -> None:
    with pytest.raises(CompilationError, match="only supported on tables and views"):
        apply_tags(_relation("materialized_view"), relation_tags={"owner": "data"})
