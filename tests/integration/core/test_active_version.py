"""get_active_version reads the pointer and falls back to MAX(version)."""

import pytest
from sqlalchemy import text
from sqlalchemy.orm import Session

from app.core.active_version import get_active_version

pytestmark = pytest.mark.integration


@pytest.fixture(autouse=True)
def _clean(test_engine):
    yield
    with test_engine.begin() as conn:
        conn.execute(text("DELETE FROM public.data_active_version"))
        conn.execute(text("TRUNCATE public.nn_catchments"))


def _insert_nn_version(session: Session, version: int) -> None:
    session.execute(
        text(
            "INSERT INTO public.nn_catchments "
            "(id, version, geometry, name, attributes) VALUES "
            "(gen_random_uuid(), :v, ST_GeomFromText('POLYGON((0 0,0 1,1 1,1 0,0 0))', 27700), "
            "'x', '{}')"
        ),
        {"v": version},
    )
    session.commit()


def _point_at(session: Session, table: str, version: int) -> None:
    session.execute(
        text(
            "INSERT INTO public.data_active_version (table_name, active_version) "
            "VALUES (:t, :v)"
        ),
        {"t": table, "v": version},
    )
    session.commit()


def test_falls_back_to_max_when_no_pointer_row(test_engine):
    with Session(bind=test_engine) as session:
        _insert_nn_version(session, 1)
        _insert_nn_version(session, 2)
        assert get_active_version(session, "nn_catchments") == 2


def test_pointer_row_wins_over_max(test_engine):
    with Session(bind=test_engine) as session:
        _insert_nn_version(session, 1)
        _insert_nn_version(session, 2)
        _point_at(session, "nn_catchments", 1)
        assert get_active_version(session, "nn_catchments") == 1


def test_empty_table_without_pointer_reads_version_one(test_engine):
    with Session(bind=test_engine) as session:
        assert get_active_version(session, "nn_catchments") == 1


def test_rejects_unsafe_identifier(test_engine):
    with (
        Session(bind=test_engine) as session,
        pytest.raises(ValueError, match="identifier"),
    ):
        get_active_version(session, "nn_catchments; DROP TABLE users; --")
