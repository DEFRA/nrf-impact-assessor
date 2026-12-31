"""The registered ORM schema matches the committed baseline.

Moving model classes into new modules or packages must not drop or change a
table, column, index or constraint. The baseline is regenerated with
``scripts/snapshot_schema_metadata.py`` only for an intended schema change,
in the same PR as its Alembic revision.
"""

import json

from snapshot_schema_metadata import BASELINE_PATH, build_snapshot

from app.models.metadata import target_metadata


def _baseline() -> dict:
    return json.loads(BASELINE_PATH.read_text())


def test_registered_tables_match_baseline():
    assert sorted(build_snapshot(target_metadata)) == sorted(_baseline())


def test_table_definitions_match_baseline():
    snapshot = build_snapshot(target_metadata)
    baseline = _baseline()

    changed = [key for key in baseline if snapshot.get(key) != baseline[key]]

    assert changed == [], (
        f"Schema differs from {BASELINE_PATH} for {changed}. If the change is "
        "intended, add an Alembic revision and re-run "
        "scripts/snapshot_schema_metadata.py"
    )
