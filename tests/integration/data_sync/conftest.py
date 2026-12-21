"""Fixtures shared by the data_sync integration tests."""

import pytest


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
