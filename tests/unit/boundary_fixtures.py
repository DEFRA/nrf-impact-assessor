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
from shapely.geometry import Polygon

UNIT_SQUARE = Polygon([(0, 0), (1, 0), (1, 1), (0, 1)])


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
