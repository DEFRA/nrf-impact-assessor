"""Moving the active-version pointer for reference tables (DM-4 rollback).

Reading the pointer is get_active_version in nrf_impact_core/active_version.py,
which the assessments use. Writing it is a service operation and stays here.
"""

from sqlalchemy import text
from sqlalchemy.orm import Session

from nrf_impact_core.active_version import get_active_version
from nrf_impact_core.sql import assert_safe_identifier


def set_active_version(session: Session, table: str, version: int) -> None:
    """Point `table`'s active version at `version` (upsert)."""
    assert_safe_identifier(table, "table")
    session.execute(
        text(
            "INSERT INTO public.data_active_version (table_name, active_version, updated_at) "
            "VALUES (:t, :v, now()) "
            "ON CONFLICT (table_name) DO UPDATE SET "
            "active_version = EXCLUDED.active_version, updated_at = now()"
        ),
        {"t": table, "v": version},
    )


def rollback_table(session: Session, table: str) -> tuple[int, int]:
    """Move `table`'s active version back one step.

    Returns (from_version, to_version). Raises ValueError if the version
    below the current active one has no retained rows (nothing to roll back
    to) — this is expected once two rollbacks are attempted in a row, or
    before any prior version was ever retained.
    """
    assert_safe_identifier(table, "table")
    current = get_active_version(session, table)
    target = current - 1
    exists = None
    if target >= 1:
        exists = session.execute(
            text(f"SELECT 1 FROM public.{table} WHERE version = :v LIMIT 1"),  # noqa: S608
            {"v": target},
        ).fetchone()
    if exists is None:
        msg = (
            f"no retained previous version to roll back to for table {table!r} "
            f"(current active version {current})"
        )
        raise ValueError(msg)
    set_active_version(session, table, target)
    return current, target
