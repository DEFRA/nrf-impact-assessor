#!/usr/bin/env python3
"""Write the registered ORM schema to a JSON baseline.

The schema snapshot test compares ``app.models.metadata.target_metadata``
with this baseline, so moving model classes between modules or packages
cannot silently drop a table, column, index or constraint. Re-run this only
when a schema change is intended, in the same PR as its Alembic revision:

    uv run python scripts/snapshot_schema_metadata.py
"""

import json
from pathlib import Path
from typing import Any

from sqlalchemy import (
    CheckConstraint,
    Column,
    DefaultClause,
    ForeignKeyConstraint,
    Identity,
    Index,
    MetaData,
    PrimaryKeyConstraint,
    Table,
    UniqueConstraint,
)
from sqlalchemy.dialects import postgresql

BASELINE_PATH = Path("tests/data/expected/schema_metadata.json")

_DIALECT = postgresql.dialect()


def _server_default(column: Column) -> str | None:
    match column.server_default:
        case None:
            return None
        case Identity():
            return "IDENTITY"
        case DefaultClause(arg=arg):
            return str(arg)
    return repr(column.server_default)


def _column(column: Column) -> dict[str, Any]:
    return {
        "name": column.name,
        "type": column.type.compile(dialect=_DIALECT),
        "nullable": column.nullable,
        "primary_key": column.primary_key,
        "server_default": _server_default(column),
    }


def _index(index: Index) -> dict[str, Any]:
    return {
        "name": index.name,
        "columns": [str(expression) for expression in index.expressions],
        "unique": index.unique,
        "using": index.dialect_options["postgresql"]["using"],
        "where": (
            str(where)
            if (where := index.dialect_options["postgresql"]["where"]) is not None
            else None
        ),
    }


def _constraint(constraint: Any) -> dict[str, Any] | None:
    match constraint:
        case PrimaryKeyConstraint():
            return {
                "kind": "primary_key",
                "columns": [column.name for column in constraint.columns],
            }
        case UniqueConstraint():
            return {
                "kind": "unique",
                "name": constraint.name,
                "columns": [column.name for column in constraint.columns],
            }
        case CheckConstraint():
            return {
                "kind": "check",
                "name": constraint.name,
                "sql": str(constraint.sqltext),
            }
        case ForeignKeyConstraint():
            return {
                "kind": "foreign_key",
                "name": constraint.name,
                "columns": constraint.column_keys,
                "references": [
                    element.target_fullname for element in constraint.elements
                ],
                "ondelete": constraint.ondelete,
            }
    return None


def _sort_key(entry: dict[str, Any]) -> str:
    return json.dumps(entry, sort_keys=True)


def _table(table: Table) -> dict[str, Any]:
    constraints = [
        entry
        for constraint in table.constraints
        if (entry := _constraint(constraint)) is not None
    ]
    return {
        "columns": [_column(column) for column in table.columns],
        "indexes": sorted((_index(index) for index in table.indexes), key=_sort_key),
        "constraints": sorted(constraints, key=_sort_key),
    }


def build_snapshot(metadata: MetaData) -> dict[str, Any]:
    """Describe every table on ``metadata`` in a stable, comparable form."""
    return {key: _table(metadata.tables[key]) for key in sorted(metadata.tables)}


def main() -> None:
    from app.models.metadata import target_metadata

    snapshot = build_snapshot(target_metadata)
    BASELINE_PATH.write_text(json.dumps(snapshot, indent=2, sort_keys=True) + "\n")
    print(f"Wrote {len(snapshot)} tables to {BASELINE_PATH}")


if __name__ == "__main__":
    main()
