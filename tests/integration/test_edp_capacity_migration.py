"""Migration 3b2cd5277a01 adds edps.capacity: EDP 1 (Norfolk) is backfilled
with 15,780 units, and the database refuses an EDP with no capacity or a
capacity of 0. Downgrades and upgrades again."""

from collections.abc import Iterator

import pytest
from sqlalchemy import inspect, text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import IntegrityError

from tests.integration.conftest import run_alembic, scratch_database

pytestmark = pytest.mark.integration

MIGRATION_DB = "test_nrf_impact_edp_capacity"
REVISION = "3b2cd5277a01"
PREVIOUS_REVISION = "9a4d7c2b1e30"


@pytest.fixture
def engine() -> Iterator[Engine]:
    """A database migrated to the revision before the capacity column."""
    with scratch_database(MIGRATION_DB) as engine:
        run_alembic(MIGRATION_DB, "upgrade", PREVIOUS_REVISION)
        yield engine


def _columns(engine: Engine) -> set[str]:
    return {c["name"] for c in inspect(engine).get_columns("edps", schema="public")}


def _insert_edp(engine: Engine, capacity: int | None) -> None:
    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO public.edps (id, name, start_date, capacity) "
                "VALUES (2, 'Second EDP', DATE '2027-01-01', :capacity)"
            ),
            {"capacity": capacity},
        )


def test_backfills_the_norfolk_edp_capacity(engine: Engine):
    run_alembic(MIGRATION_DB, "upgrade", REVISION)

    with engine.connect() as conn:
        capacity = conn.execute(
            text("SELECT capacity FROM public.edps WHERE id = 1")
        ).scalar_one()
    assert capacity == 15780


@pytest.mark.parametrize(
    ("capacity", "constraint"),
    [(None, 'null value in column "capacity"'), (0, "ck_edps_capacity")],
)
def test_refuses_an_edp_without_a_positive_capacity(
    engine: Engine, capacity: int | None, constraint: str
):
    run_alembic(MIGRATION_DB, "upgrade", REVISION)

    with pytest.raises(IntegrityError, match=constraint):
        _insert_edp(engine, capacity)


def test_downgrades_and_upgrades_again(engine: Engine):
    run_alembic(MIGRATION_DB, "upgrade", REVISION)
    run_alembic(MIGRATION_DB, "downgrade", PREVIOUS_REVISION)

    assert "capacity" not in _columns(engine)

    run_alembic(MIGRATION_DB, "upgrade", REVISION)

    assert "capacity" in _columns(engine)
