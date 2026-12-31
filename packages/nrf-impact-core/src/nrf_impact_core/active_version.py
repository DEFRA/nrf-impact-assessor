"""Which version of each reference table reads should use.

Retention keeps MAX(version) and MAX(version)-1 per table (see
old_version_cleanup_sql in app/data_sync/restore.py). Reads that need "the
live version" resolve the data_active_version pointer instead of computing
MAX(version) directly, so a rollback (moving the pointer back one step)
changes what reads see. When no pointer row exists yet for a table,
get_active_version falls back to MAX(version).

Only the read lives in core. Moving the pointer (set_active_version,
rollback_table) is a service operation in app/data_sync/active_version.py.
"""

from sqlalchemy import text
from sqlalchemy.orm import Session

from nrf_impact_core.sql import assert_safe_identifier


def get_active_version(session: Session, table: str) -> int:
    """Return the version reads should use for `table`."""
    assert_safe_identifier(table, "table")
    query = f"SELECT COALESCE((SELECT active_version FROM public.data_active_version WHERE table_name = :t), (SELECT MAX(version) FROM public.{table}))"  # noqa: S608,E501
    row = session.execute(text(query), {"t": table}).fetchone()
    return row[0] if row and row[0] is not None else 1
