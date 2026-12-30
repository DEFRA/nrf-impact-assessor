"""Tests for the /edps request validation and API key check."""

from unittest.mock import MagicMock

import pytest
from fastapi.testclient import TestClient

from app.common.auth import API_KEY_HEADER, require_api_key
from app.config import config
from app.main import app

URL = "/edps"


@pytest.fixture
def client(mocker):
    mocker.patch("app.edps.router._get_repository", return_value=MagicMock())
    mocker.patch(
        "app.edps.router.store.get_edp",
        side_effect=AssertionError("must not be reached for an invalid id"),
    )
    return TestClient(app)


@pytest.mark.parametrize("edp_id", ["0", "-1", "abc"])
def test_get_rejects_an_invalid_id(client, edp_id):
    assert client.get(f"{URL}/{edp_id}").status_code == 422


@pytest.mark.parametrize("api_key", [None, "wrong-key"])
def test_get_rejects_a_request_without_a_valid_api_key(client, mocker, api_key):
    app.dependency_overrides.pop(require_api_key, None)
    mocker.patch.object(config, "impact_assessor_api_key", "expected-key")
    headers = {API_KEY_HEADER: api_key} if api_key else {}

    response = client.get(f"{URL}/1", headers=headers)

    assert response.status_code == 401


def test_list_rejects_a_request_without_a_valid_api_key(client, mocker):
    app.dependency_overrides.pop(require_api_key, None)
    mocker.patch.object(config, "impact_assessor_api_key", "expected-key")

    response = client.get(URL)

    assert response.status_code == 401
