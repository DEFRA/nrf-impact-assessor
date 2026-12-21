"""Tests for the POST /boundary-lpas endpoint.

The boundary goes through the same parsing and validation as
/compare-boundaries, which its own tests cover rule by rule. These tests cover
what is particular to this endpoint, with one rejection of each kind to show
it is wired in.
"""

import json
from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient

from app.boundary.lpas import UnnamedLpaError
from app.main import app
from tests.conftest import LPA_BROADLAND, LPA_NORTH_NORFOLK
from tests.unit.boundary_fixtures import (
    BNG_CRS,
    ORIGIN_EASTING,
    ORIGIN_NORTHING,
    POLYGON_WITH_HOLE,
    UNSUPPORTED_CRS_POLYGON,
    bng_rectangle,
    to_wgs84,
)

ENDPOINT = "/boundary-lpas"
FIND_LPAS = "app.boundary.router.find_intersecting_lpas"
SIDE = 100

BNG_SQUARE = bng_rectangle(width=SIDE, height=SIDE)


@pytest.fixture
def client():
    return TestClient(app)


def _find_lpas(client, boundary):
    return client.post(ENDPOINT, json={"boundary": boundary})


class TestLpasFound:
    def test_returns_the_lpa_names(self, client):
        with patch(FIND_LPAS, return_value=[LPA_BROADLAND, LPA_NORTH_NORFOLK]):
            response = _find_lpas(client, BNG_SQUARE)

        assert response.status_code == 200
        assert response.json() == {"lpaNames": [LPA_BROADLAND, LPA_NORTH_NORFOLK]}

    def test_returns_an_empty_list_when_none_overlap(self, client):
        with patch(FIND_LPAS, return_value=[]):
            response = _find_lpas(client, BNG_SQUARE)

        assert response.status_code == 200
        assert response.json() == {"lpaNames": []}

    @pytest.mark.parametrize(
        "boundary",
        [
            pytest.param(BNG_SQUARE, id="bng"),
            pytest.param(to_wgs84(BNG_SQUARE), id="wgs84"),
            pytest.param(
                {
                    "type": "Feature",
                    "crs": BNG_CRS,
                    "properties": {},
                    "geometry": {
                        "type": "Polygon",
                        "coordinates": BNG_SQUARE["coordinates"],
                    },
                },
                id="feature",
            ),
        ],
    )
    def test_looks_up_the_boundary_in_british_national_grid(self, client, boundary):
        with patch(FIND_LPAS, return_value=[LPA_BROADLAND]) as find:
            _find_lpas(client, boundary)

        gdf = find.call_args.args[0]
        assert gdf.crs.to_epsg() == 27700
        assert gdf.geometry.iloc[0].bounds == pytest.approx(
            (
                ORIGIN_EASTING,
                ORIGIN_NORTHING,
                ORIGIN_EASTING + SIDE,
                ORIGIN_NORTHING + SIDE,
            ),
            abs=0.01,
        )


class TestUnnamedLpa:
    def test_fails_rather_than_return_an_incomplete_list(self, client):
        with patch(FIND_LPAS, side_effect=UnnamedLpaError(["lpa-id"])):
            response = _find_lpas(client, BNG_SQUARE)

        assert response.status_code == 500
        detail = response.json()["detail"]
        assert detail["error"] == "unnamed_lpa"
        assert detail["boundary"] is None
        assert "lpa-id" not in response.text


class TestRejectedRequests:
    @pytest.mark.parametrize(
        ("boundary", "status", "code"),
        [
            pytest.param(POLYGON_WITH_HOLE, 400, "geometry_has_holes", id="hole"),
            pytest.param(
                UNSUPPORTED_CRS_POLYGON, 422, "unsupported_crs", id="unsupported-crs"
            ),
        ],
    )
    def test_names_the_problem_with_the_boundary(self, client, boundary, status, code):
        with patch(FIND_LPAS) as find:
            response = _find_lpas(client, boundary)

        assert response.status_code == status
        detail = response.json()["detail"]
        assert detail["error"] == code
        assert detail["boundary"] == "boundary"
        assert detail["message"].startswith("boundary ")
        find.assert_not_called()

    @pytest.mark.parametrize(
        "body",
        [
            pytest.param({}, id="missing"),
            pytest.param({"boundary": "square"}, id="not-an-object"),
        ],
    )
    def test_rejects_a_malformed_request(self, client, body):
        response = client.post(ENDPOINT, json=body)

        assert response.status_code == 400
        assert response.json()["detail"]["error"] == "invalid_request"

    def test_rejects_an_unknown_key_without_echoing_the_boundary(self, client):
        response = client.post(ENDPOINT, json={"boundary": BNG_SQUARE, "extra": 1})

        assert response.status_code == 400
        assert response.json()["detail"]["error"] == "invalid_request"
        assert str(ORIGIN_EASTING) not in response.text

    @pytest.mark.parametrize(
        ("spare_bytes", "expected_status"),
        [pytest.param(0, 200, id="at-limit"), pytest.param(-1, 413, id="over-limit")],
    )
    def test_limits_the_body_size(self, client, spare_bytes, expected_status):
        body = json.dumps({"boundary": BNG_SQUARE}).encode()

        with (
            patch(
                "app.boundary.router._max_boundary_lpas_body_bytes",
                len(body) + spare_bytes,
            ),
            patch(FIND_LPAS, return_value=[LPA_BROADLAND]),
        ):
            response = client.post(ENDPOINT, content=body)

        assert response.status_code == expected_status
