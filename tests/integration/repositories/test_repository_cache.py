"""Spatial query results are cached on each Repository, against PostGIS."""

import geopandas as gpd
import pytest
from shapely.geometry import Polygon
from sqlalchemy.engine import Engine

from app.gcn.models import GcnRiskZones
from nrf_impact_core import timings
from nrf_impact_core.repository import Repository, clear_spatial_caches

pytestmark = pytest.mark.integration


def _site() -> gpd.GeoDataFrame:
    return gpd.GeoDataFrame(
        geometry=[Polygon([(0, 0), (100, 0), (100, 100), (0, 100)])],
        crs="EPSG:27700",
    )


def _risk_zones(repository: Repository) -> gpd.GeoDataFrame:
    return repository.intersection_postgis(
        _site(),
        overlay_table=GcnRiskZones,
        overlay_filter=GcnRiskZones.version >= 1,
        overlay_columns=[],
        json_extracts={"attributes": ["RZ"]},
    )


def test_intersection_cache_is_scoped_to_the_repository(
    test_engine: Engine, clean_reference_tables: None
):
    first = Repository(test_engine)
    second = Repository(test_engine)

    with timings.collect() as collected:
        _risk_zones(first)
        _risk_zones(first)
        _risk_zones(second)

    assert "intersection_cache_miss=2 intersection_cache_hit=1" in collected.summary()


def test_clear_spatial_caches_forces_a_fresh_query(
    test_engine: Engine, clean_reference_tables: None
):
    repository = Repository(test_engine)
    _risk_zones(repository)

    clear_spatial_caches()
    with timings.collect() as collected:
        _risk_zones(repository)

    assert "intersection_cache_miss=1" in collected.summary()
    assert "intersection_cache_hit" not in collected.summary()


def test_from_url_queries_the_database(
    test_engine: Engine, clean_reference_tables: None
):
    with Repository.from_url(test_engine.url) as repository:
        assert _risk_zones(repository).empty
