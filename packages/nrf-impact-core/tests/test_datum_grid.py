"""Conversions refuse to run without the OSTN15 grid."""

import geopandas as gpd
import pytest
from pyproj.transformer import TransformerGroup
from shapely.geometry import Point

from nrf_impact_core.spatial import datum_grid
from nrf_impact_core.spatial.datum_grid import MissingDatumGridError, reproject

WGS84 = "EPSG:4326"
BNG = "EPSG:27700"


@pytest.fixture(autouse=True)
def forget_earlier_checks():
    datum_grid.require_grid.cache_clear()
    yield
    datum_grid.require_grid.cache_clear()


@pytest.fixture
def norwich() -> gpd.GeoDataFrame:
    return gpd.GeoDataFrame(geometry=[Point(1.29, 52.63)], crs=WGS84)


def test_reproject_uses_the_grid(norwich):
    point = reproject(norwich, BNG).geometry.iloc[0]
    # Without the grid this is (622747.49, 308664.57), about 3.2m away.
    assert (point.x, point.y) == pytest.approx((622746.08, 308661.76), abs=0.01)


def test_reproject_fails_without_the_grid(norwich, monkeypatch):
    monkeypatch.setattr(datum_grid, "grid_available", lambda: False)
    with pytest.raises(MissingDatumGridError, match="datum_grid"):
        reproject(norwich, BNG)


def test_works_once_the_grid_is_installed(norwich, monkeypatch):
    monkeypatch.setattr(datum_grid, "grid_available", lambda: False)
    with pytest.raises(MissingDatumGridError):
        reproject(norwich, BNG)
    monkeypatch.setattr(datum_grid, "grid_available", lambda: True)
    assert reproject(norwich, BNG).crs == BNG


def test_grid_available_follows_pyproj(monkeypatch):
    monkeypatch.setattr(TransformerGroup, "best_available", False)
    assert not datum_grid.grid_available()


def test_install_rejects_a_grid_with_the_wrong_checksum(monkeypatch, tmp_path):
    grid = tmp_path / "grid.tif"
    grid.write_bytes(b"not the grid")
    monkeypatch.setattr(datum_grid, "GRID_URL", grid.as_uri())
    with pytest.raises(SystemExit, match="checksum"):
        datum_grid.install()
