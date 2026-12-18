"""Boundary files shared by the unit tests of the boundary endpoints and loader.

Every fixture states its CRS: a shapefile's through its .prj, a GeoJSON's through
a `crs` member, and neither when it is left out.
"""

import json
import tempfile
import zipfile
from io import BytesIO
from pathlib import Path

import geopandas as gpd
from pyproj import Transformer
from shapely.geometry import Polygon

UNIT_SQUARE = Polygon([(0, 0), (1, 0), (1, 1), (0, 1)])

# South-west corner of the BNG boundaries the endpoint tests build, in Norfolk.
ORIGIN_EASTING = 600_000
ORIGIN_NORTHING = 300_000
BNG_CRS = {"type": "name", "properties": {"name": "urn:ogc:def:crs:EPSG::27700"}}


def shapefile_zip(
    polygon: Polygon = UNIT_SQUARE,
    *,
    crs: str | None = None,
    prj_text: str | None = None,
    stem: str = "boundary",
) -> bytes:
    """A zip holding one shapefile.

    Args:
        polygon: The boundary, in the coordinates of whichever CRS is given.
        crs: The CRS GeoPandas writes to the .prj. None writes no .prj, so the
            shapefile has no CRS.
        prj_text: Replaces the .prj with this text, as ArcGIS words one.
        stem: The shapefile's name without its extension.
    """
    gdf = gpd.GeoDataFrame({"id": [1]}, geometry=[polygon], crs=crs)
    with tempfile.TemporaryDirectory() as tmpdir:
        gdf.to_file(Path(tmpdir) / f"{stem}.shp")
        if prj_text is not None:
            (Path(tmpdir) / f"{stem}.prj").write_text(prj_text)
        buffer = BytesIO()
        with zipfile.ZipFile(buffer, "w") as zf:
            for file in sorted(Path(tmpdir).glob(f"{stem}.*")):
                zf.write(file, file.name)
    return buffer.getvalue()


def geojson_bytes_of_type(
    geom_type: str, coordinates: list, *, crs_name: str | None = None
) -> bytes:
    """A GeoJSON FeatureCollection of one geometry of any type.

    Args:
        geom_type: The geometry's GeoJSON type.
        coordinates: Its coordinates.
        crs_name: The CRS to declare in a `crs` member. None declares none.
    """
    geojson: dict = {"type": "FeatureCollection"}
    if crs_name is not None:
        geojson["crs"] = {"type": "name", "properties": {"name": crs_name}}
    geojson["features"] = [
        {
            "type": "Feature",
            "geometry": {"type": geom_type, "coordinates": coordinates},
            "properties": {"name": "test"},
        }
    ]
    return json.dumps(geojson).encode()


def bng_rectangle(width: int = 100, height: int = 100, shift_east: int = 0) -> dict:
    """A rectangular GeoJSON polygon in BNG, its `crs` member declaring it.

    Its south-west corner is the origin, moved `shift_east` metres east.
    """
    west = ORIGIN_EASTING + shift_east
    south = ORIGIN_NORTHING
    return {
        "type": "Polygon",
        "crs": BNG_CRS,
        "coordinates": [
            [
                [west, south],
                [west + width, south],
                [west + width, south + height],
                [west, south + height],
                [west, south],
            ]
        ],
    }


def to_wgs84(polygon: dict) -> dict:
    """The outer ring of a BNG GeoJSON polygon, reprojected to WGS84.

    No `crs` member, as RFC 7946 GeoJSON is WGS84 by definition.
    """
    transformer = Transformer.from_crs(27700, 4326, always_xy=True)
    return {
        "type": "Polygon",
        "coordinates": [
            [list(transformer.transform(x, y)) for x, y in polygon["coordinates"][0]]
        ],
    }


# A WGS84 polygon with a hole, which every boundary endpoint refuses.
POLYGON_WITH_HOLE = {
    "type": "Polygon",
    "coordinates": [
        [[1.0, 52.0], [1.01, 52.0], [1.01, 52.01], [1.0, 52.01], [1.0, 52.0]],
        [
            [1.002, 52.002],
            [1.003, 52.002],
            [1.003, 52.003],
            [1.002, 52.003],
            [1.002, 52.002],
        ],
    ],
}
# A WGS84 polygon declaring Web Mercator, a CRS no boundary endpoint accepts.
UNSUPPORTED_CRS_POLYGON = {
    **to_wgs84(bng_rectangle()),
    "crs": {"type": "name", "properties": {"name": "EPSG:3857"}},
}
