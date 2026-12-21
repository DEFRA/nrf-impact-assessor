"""Shared test utilities for unit/api tests."""

import json
from unittest.mock import patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.common.tracing import TraceIdMiddleware
from app.test.router import router as test_router

# The /test router on its own, isolated from the testing_enabled flag in
# main.py, with the tracing middleware the production app mounts so an
# `x-cdp-request-id` header drives ctx_trace_id during a request.
_test_router_app = FastAPI()
_test_router_app.add_middleware(TraceIdMiddleware)
_test_router_app.include_router(test_router, prefix="/test")
test_router_client = TestClient(_test_router_app)


@pytest.fixture(autouse=True)
def _no_excluded_areas():
    """Default every endpoint test to "no exclusion zones hit".

    /check-boundary queries exclusion zones before EDP areas, so without this
    each test that gets past validation would fall through to a real PostGIS
    connection. Exclusion-specific tests override it with their own @patch,
    which takes precedence over this fixture.
    """
    with patch(
        "app.boundary.router._find_intersecting_excluded_areas", return_value=[]
    ):
        yield


@pytest.fixture(autouse=True)
def _no_catchments():
    """Default every endpoint test to "no NN catchments hit".

    /check-boundary queries catchments whenever an EDP is returned, so without
    this each test that mocks a non-empty EDP result would fall through to a
    real PostGIS connection. Catchment-specific tests override it with their
    own @patch, which takes precedence over this fixture.
    """
    with patch("app.boundary.router._find_intersecting_catchments", return_value=[]):
        yield


@pytest.fixture(autouse=True)
def _within_edp():
    """Default every endpoint test to "wholly within the EDP".

    /check-boundary runs the within-EDP query for every valid geometry, so
    without this each test that gets past validation would fall through to a
    real PostGIS connection. Defaulting to within leaves the EDP list as
    `_find_intersecting_edps` returned it; tests of a boundary crossing the EDP
    edge override it with their own @patch, which takes precedence.
    """
    with patch("app.boundary.router._is_within_edp", return_value=True):
        yield


def _make_geojson_bytes(
    coordinates: list | None = None,
    crs: str | None = None,
) -> bytes:
    """Create a minimal GeoJSON FeatureCollection as bytes."""
    if coordinates is None:
        coordinates = [[[0, 0], [1, 0], [1, 1], [0, 1], [0, 0]]]

    geojson = {
        "type": "FeatureCollection",
        "features": [
            {
                "type": "Feature",
                "geometry": {
                    "type": "Polygon",
                    "coordinates": coordinates,
                },
                "properties": {"name": "test"},
            }
        ],
    }
    if crs:
        geojson["crs"] = {
            "type": "name",
            "properties": {"name": crs},
        }
    return json.dumps(geojson).encode()
