"""Tests for PUT /test/edps/{edp_id}/capacity request validation."""

from unittest.mock import MagicMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.common.auth import API_KEY_HEADER, require_api_key
from app.config import config
from app.main import app, protected_dependencies
from app.test.edp_capacity import router

# A minimal app with just this router, mounted as main.py mounts it, so the
# tests don't depend on the testing_enabled flag it is mounted under.
_app = FastAPI()
_app.include_router(router, prefix="/test", dependencies=protected_dependencies)
_app.dependency_overrides = app.dependency_overrides

URL = "/test/edps"


@pytest.fixture
def client(mocker):
    mocker.patch("app.test.edp_capacity._get_repository", return_value=MagicMock())
    mocker.patch(
        "app.test.edp_capacity.store.set_edp_capacity",
        side_effect=AssertionError("must not be reached for an invalid request"),
    )
    return TestClient(_app)


@pytest.mark.parametrize("edp_id", ["0", "-1", "abc"])
def test_rejects_an_invalid_id(client, edp_id):
    response = client.put(f"{URL}/{edp_id}/capacity", json={"capacity": 1})

    assert response.status_code == 422


@pytest.mark.parametrize(
    "body",
    [
        {},
        {"capacity": 0},
        {"capacity": -1},
        {"capacity": 1.5},
        {"capacity": "lots"},
        {"capacity": True},
        {"capacity": "5"},
        {"capacity": 5.0},
        {"capacity": 2_147_483_648},
    ],
)
def test_rejects_an_invalid_capacity(client, body):
    response = client.put(f"{URL}/1/capacity", json=body)

    assert response.status_code == 422


@pytest.mark.parametrize("api_key", [None, "wrong-key"])
def test_rejects_a_request_without_a_valid_api_key(client, mocker, api_key):
    app.dependency_overrides.pop(require_api_key, None)
    mocker.patch.object(config, "impact_assessor_api_key", "expected-key")
    headers = {API_KEY_HEADER: api_key} if api_key else {}

    response = client.put(f"{URL}/1/capacity", json={"capacity": 1}, headers=headers)

    assert response.status_code == 401
