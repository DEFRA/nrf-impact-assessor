"""/edps against PostGIS: read an EDP and the housing units it can commit to."""

from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient

from app.main import app
from app.repositories.repository import Repository
from tests.integration.conftest import TEST_EDP_CAPACITY, insert_base_price

pytestmark = pytest.mark.integration

URL = "/edps"


@pytest.fixture
def client(repository: Repository):
    with patch("app.edps.router._get_repository", return_value=repository):
        yield TestClient(app)


def test_returns_the_edp_with_its_capacity(client: TestClient, repository: Repository):
    insert_base_price(repository)

    response = client.get(f"{URL}/1")

    assert response.status_code == 200
    assert response.json() == {
        "id": 1,
        "name": "Test EDP",
        "startDate": "2026-01-01",
        "capacity": TEST_EDP_CAPACITY,
    }


def test_returns_404_for_an_unknown_edp(client: TestClient):
    response = client.get(f"{URL}/99")

    assert response.status_code == 404
    assert response.json() == {"detail": "No EDP with id 99"}
