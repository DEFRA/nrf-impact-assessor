"""Fixtures shared by the data_sync integration tests."""

from collections.abc import Iterator

import pytest
from sqlalchemy import text
from sqlalchemy.engine import Engine

from tests.integration.conftest import SYNC_TABLES


@pytest.fixture(autouse=True)
def localstack_credentials(monkeypatch: pytest.MonkeyPatch) -> None:
    """Give boto3 dummy credentials to sign its LocalStack S3 requests with.

    LocalStack accepts any credentials, but boto3 raises NoCredentialsError
    when it has none. These replace any real ones in the caller's shell, so
    the tests never use them.
    """
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test")
    monkeypatch.delenv("AWS_SESSION_TOKEN", raising=False)
    monkeypatch.delenv("AWS_PROFILE", raising=False)


def _reset_sync_state(engine: Engine) -> None:
    """Empty the sync bookkeeping tables and every table a sync can load."""
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM public.data_load_history"))
        conn.execute(text("DELETE FROM public.data_rollback_event"))
        conn.execute(text("DELETE FROM public.data_sync_run"))
        conn.execute(text("DELETE FROM public.data_active_version"))
        for table in SYNC_TABLES:
            conn.execute(text(f"TRUNCATE public.{table} CASCADE"))


@pytest.fixture(autouse=True)
def clean_sync_state(test_engine: Engine) -> Iterator[None]:
    """Reset the sync state around each test, even when an assertion fails."""
    _reset_sync_state(test_engine)
    yield
    _reset_sync_state(test_engine)
