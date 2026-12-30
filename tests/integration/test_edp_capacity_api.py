"""/test/edps/{edp_id}/capacity against PostGIS."""

from unittest.mock import patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.main import app
from app.repositories.repository import Repository
from app.test.edp_capacity import router as edp_capacity_router
from tests.conftest import UNKNOWN_EDP_DETAIL, UNKNOWN_EDP_ID
from tests.integration.conftest import insert_base_price

pytestmark = pytest.mark.integration

NEW_CAPACITY = 1_000_000

# The test endpoint is mounted only when API_TESTING_ENABLED is on, so it gets
# a minimal app of its own.
_test_app = FastAPI()
_test_app.include_router(edp_capacity_router, prefix="/test")


@pytest.fixture
def client(repository: Repository):
    with (
        patch("app.edps.router._get_repository", return_value=repository),
        patch("app.test.edp_capacity._get_repository", return_value=repository),
    ):
        yield TestClient(app), TestClient(_test_app)


def test_sets_the_capacity_and_the_edp_reports_it_after(client, repository: Repository):
    insert_base_price(repository)
    api, test_api = client

    response = test_api.put("/test/edps/1/capacity", json={"capacity": NEW_CAPACITY})

    assert response.status_code == 200
    assert response.json()["capacity"] == NEW_CAPACITY
    assert api.get("/edps/1").json()["capacity"] == NEW_CAPACITY


def test_returns_404_for_an_unknown_edp(client):
    _, test_api = client

    response = test_api.put(
        f"/test/edps/{UNKNOWN_EDP_ID}/capacity", json={"capacity": NEW_CAPACITY}
    )

    assert response.status_code == 404
    assert response.json() == {"detail": UNKNOWN_EDP_DETAIL}
