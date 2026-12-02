"""Shared fixtures for the data-sync integration tests."""

import pytest


@pytest.fixture(autouse=True)
def localstack_credentials(monkeypatch):
    """Give boto3 the dummy credentials LocalStack accepts.

    Without them boto3 raises ``NoCredentialsError`` on a machine or CI runner
    with no AWS configuration. Setting them here also keeps a developer's real
    credentials from being sent to the LocalStack endpoint.
    """
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test")
    monkeypatch.delenv("AWS_SESSION_TOKEN", raising=False)
    monkeypatch.delenv("AWS_PROFILE", raising=False)
