"""CRS handling in load_boundary that depends on how GDAL reads the file.

Covers ESRI-flavoured .prj files (what ArcGIS writes for a shapefile) and the
coordinate order of a GeoJSON that declares EPSG:4326.
"""

import json
import tempfile
import zipfile
from io import BytesIO
from pathlib import Path

import geopandas as gpd
import pytest
from pyproj import Transformer
from shapely.geometry import Polygon

from app.boundary.loading import load_boundary

# ArcGIS names the grid "British_National_Grid" and the datum "D_OSGB_1936"
# rather than using the EPSG:27700 WKT that GeoPandas writes.
ESRI_BNG_PRJ = (
    'PROJCS["British_National_Grid",GEOGCS["GCS_OSGB_1936",'
    'DATUM["D_OSGB_1936",SPHEROID["Airy_1830",6377563.396,299.3249646]],'
    'PRIMEM["Greenwich",0.0],UNIT["Degree",0.0174532925199433]],'
    'PROJECTION["Transverse_Mercator"],PARAMETER["False_Easting",400000.0],'
    'PARAMETER["False_Northing",-100000.0],PARAMETER["Central_Meridian",-2.0],'
    'PARAMETER["Scale_Factor",0.9996012717],PARAMETER["Latitude_Of_Origin",49.0],'
    'UNIT["Meter",1.0]]'
)
ESRI_WGS84_PRJ = (
    'GEOGCS["GCS_WGS_1984",DATUM["D_WGS_1984",'
    'SPHEROID["WGS_1984",6378137.0,298.257223563]],'
    'PRIMEM["Greenwich",0.0],UNIT["Degree",0.0174532925199433]]'
)

# A 200 m square near Norwich in BNG, and a ~1 km square in the same area in
# WGS84 as [lon, lat].
BNG_SQUARE = Polygon(
    [(620000, 310000), (620200, 310000), (620200, 310200), (620000, 310200)]
)
BNG_SQUARE_BOUNDS = (620000, 310000, 620200, 310200)
WGS84_RING = [[1.2, 52.6], [1.21, 52.6], [1.21, 52.61], [1.2, 52.61], [1.2, 52.6]]

_BNG_FROM_WGS84 = Transformer.from_crs(4326, 27700, always_xy=True)


def _shapefile_zip_with_prj(prj_text: str, polygon: Polygon) -> bytes:
    gdf = gpd.GeoDataFrame({"id": [1]}, geometry=[polygon], crs="EPSG:27700")
    with tempfile.TemporaryDirectory() as tmpdir:
        gdf.to_file(Path(tmpdir) / "site.shp")
        (Path(tmpdir) / "site.prj").write_text(prj_text)
        buf = BytesIO()
        with zipfile.ZipFile(buf, "w") as zf:
            for file in sorted(Path(tmpdir).glob("site.*")):
                zf.write(file, file.name)
    return buf.getvalue()


def _geojson(ring: list[list[float]], crs: str) -> bytes:
    return json.dumps(
        {
            "type": "FeatureCollection",
            "crs": {"type": "name", "properties": {"name": crs}},
            "features": [
                {
                    "type": "Feature",
                    "properties": {},
                    "geometry": {"type": "Polygon", "coordinates": [ring]},
                }
            ],
        }
    ).encode()


def _expected_bng_bounds(ring: list[list[float]]) -> list[float]:
    xs, ys = zip(
        *(_BNG_FROM_WGS84.transform(lon, lat) for lon, lat in ring), strict=True
    )
    return [min(xs), min(ys), max(xs), max(ys)]


class TestEsriPrj:
    def test_esri_british_national_grid_is_read_as_epsg_27700(self):
        content = _shapefile_zip_with_prj(ESRI_BNG_PRJ, BNG_SQUARE)

        gdf = load_boundary(content, "site.zip", "site.shp")

        assert gdf.crs.to_epsg() == 27700
        assert list(gdf.total_bounds) == pytest.approx(BNG_SQUARE_BOUNDS)

    def test_esri_wgs84_is_reprojected_to_the_grid(self):
        polygon = Polygon([(lon, lat) for lon, lat in WGS84_RING[:-1]])
        content = _shapefile_zip_with_prj(ESRI_WGS84_PRJ, polygon)

        gdf = load_boundary(content, "site.zip", "site.shp")

        assert gdf.crs.to_epsg() == 27700
        assert list(gdf.total_bounds) == pytest.approx(
            _expected_bng_bounds(WGS84_RING), abs=0.01
        )


class TestGeoJsonAxisOrder:
    @pytest.mark.parametrize(
        "crs",
        [
            "urn:ogc:def:crs:EPSG::4326",
            "EPSG:4326",
            "urn:ogc:def:crs:OGC:1.3:CRS84",
        ],
        ids=["epsg-urn", "epsg-code", "crs84"],
    )
    def test_coordinates_are_read_as_longitude_then_latitude(self, crs):
        """The urn form formally means latitude first, but GeoJSON is always
        longitude first, so every declaration must read the same way."""
        gdf = load_boundary(_geojson(WGS84_RING, crs), "site.geojson")

        assert list(gdf.total_bounds) == pytest.approx(
            _expected_bng_bounds(WGS84_RING), abs=0.01
        )

    def test_latitude_first_coordinates_are_not_swapped_back(self):
        """A file written latitude first is read as longitude first, so it is
        not corrected and not rejected: its values are still a legal lon/lat.
        Pinned so a change in how the axes are read shows up here."""
        swapped = [[lat, lon] for lon, lat in WGS84_RING]

        gdf = load_boundary(
            _geojson(swapped, "urn:ogc:def:crs:EPSG::4326"), "site.geojson"
        )

        assert list(gdf.total_bounds) == pytest.approx(
            _expected_bng_bounds(swapped), abs=0.01
        )
