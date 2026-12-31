"""Conversions refuse to run without the OSTN15 grid."""

import hashlib
from unittest.mock import Mock

import geopandas as gpd
import pytest
from pyproj.exceptions import ProjError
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
    with pytest.raises(MissingDatumGridError, match="restart Python"):
        reproject(norwich, BNG)


def test_grid_is_available_when_the_known_point_converts_correctly():
    assert datum_grid.grid_available()


@pytest.mark.parametrize(
    "transform",
    [
        pytest.param({"return_value": (622747.49, 308664.57)}, id="helmert fallback"),
        pytest.param({"side_effect": ProjError("bad grid")}, id="unreadable grid"),
    ],
)
def test_grid_is_unavailable_when_proj_cannot_use_it(monkeypatch, transform):
    transformer = Mock(
        **{f"transform.{key}": value for key, value in transform.items()}
    )
    monkeypatch.setattr(
        datum_grid.Transformer, "from_crs", lambda *_, **__: transformer
    )
    assert not datum_grid.grid_available()


def test_install_replaces_a_damaged_grid(monkeypatch, tmp_path):
    payload = b"the real grid"
    source = tmp_path / "download.tif"
    source.write_bytes(payload)
    data_dir = tmp_path / "proj"
    data_dir.mkdir()
    damaged = data_dir / datum_grid.GRID_FILENAME
    damaged.write_bytes(b"part of")
    damaged.chmod(0o444)
    monkeypatch.setattr(datum_grid, "GRID_URL", source.as_uri())
    monkeypatch.setattr(datum_grid, "GRID_SHA256", hashlib.sha256(payload).hexdigest())
    monkeypatch.setattr(
        datum_grid.pyproj.datadir, "get_data_dir", lambda: str(data_dir)
    )

    assert datum_grid.install().read_bytes() == payload
    assert [file.name for file in data_dir.iterdir()] == [datum_grid.GRID_FILENAME]


def test_install_rejects_a_grid_with_the_wrong_checksum(monkeypatch, tmp_path):
    grid = tmp_path / "grid.tif"
    grid.write_bytes(b"not the grid")
    monkeypatch.setattr(datum_grid, "GRID_URL", grid.as_uri())
    with pytest.raises(SystemExit, match="checksum"):
        datum_grid.install()
