"""CRS handling in load_boundary that depends on how GDAL reads the file.

Covers ESRI-flavoured .prj files (what ArcGIS writes for a shapefile) and the
coordinate order of a GeoJSON that declares EPSG:4326.
"""

import json
import zipfile
from io import BytesIO
from unittest.mock import patch

import pytest
from pyproj import Transformer
from shapely.geometry import Polygon

from app.boundary.loading import (
    BoundaryRejectedError,
    _check_declared_geojson_crs,
    _epsg_code_name,
    _parse_geojson,
    load_boundary,
    load_boundary_with_facts,
)
from tests.unit.boundary_fixtures import geojson_bytes_of_type, shapefile_zip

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


def _geojson(ring: list[list[float]], crs: str) -> bytes:
    return geojson_bytes_of_type("Polygon", [ring], crs_name=crs)


def _expected_bng_bounds(ring: list[list[float]]) -> list[float]:
    xs, ys = zip(
        *(_BNG_FROM_WGS84.transform(lon, lat) for lon, lat in ring), strict=True
    )
    return [min(xs), min(ys), max(xs), max(ys)]


class TestEsriPrj:
    def test_esri_british_national_grid_is_read_as_epsg_27700(self):
        content = shapefile_zip(BNG_SQUARE, prj_text=ESRI_BNG_PRJ, stem="site")

        gdf = load_boundary(content, "site.zip", "site.shp")

        assert gdf.crs.to_epsg() == 27700
        assert list(gdf.total_bounds) == pytest.approx(BNG_SQUARE_BOUNDS)

    def test_esri_wgs84_is_reprojected_to_the_grid(self):
        polygon = Polygon([(lon, lat) for lon, lat in WGS84_RING[:-1]])
        content = shapefile_zip(polygon, prj_text=ESRI_WGS84_PRJ, stem="site")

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


class TestEpsgCodeName:
    @pytest.mark.parametrize(
        ("code", "expected"),
        [
            (27700, "EPSG:27700"),
            ("4326", "EPSG:4326"),
            (27700.0, "EPSG:27700"),
        ],
        ids=["int", "digit-string", "whole-float"],
    )
    def test_a_whole_number_code_is_named(self, code, expected):
        assert _epsg_code_name(code) == expected

    @pytest.mark.parametrize(
        "code",
        [True, 27700.5, "EPSG:27700", "-1", None, [27700]],
        ids=["bool", "fractional-float", "prefixed-string", "negative", "none", "list"],
    )
    def test_anything_else_is_not_a_code(self, code):
        assert _epsg_code_name(code) is None


class TestParseGeojson:
    @pytest.mark.parametrize(
        "content",
        [b"not json", b"\xff"],
        ids=["not-json", "not-utf8"],
    )
    def test_text_that_is_not_json_is_left_for_gdal_to_reject(self, content):
        assert _parse_geojson(content, ".geojson") is None

    def test_another_format_is_not_parsed(self):
        assert _parse_geojson(b"{}", ".kml") is None

    def test_a_parser_failure_other_than_bad_json_is_left_to_the_caller(self):
        """Nesting too deep raises RecursionError or a JSONDecodeError depending
        on the C stack the interpreter has, so the error is forced here."""
        content = b"[]"

        with (
            patch("app.boundary.loading.json.loads", side_effect=RecursionError),
            pytest.raises(RecursionError),
        ):
            _parse_geojson(content, ".geojson")

    @pytest.mark.parametrize("filename", ["site.geojson", "site.zip"])
    def test_nesting_too_deep_to_parse_is_unreadable(self, filename):
        """Whichever way the parser gives up, the file is reported unreadable."""
        nested = b"[" * 100_000
        if filename == "site.zip":
            buffer = BytesIO()
            with zipfile.ZipFile(buffer, "w") as zf:
                zf.writestr("site.geojson", nested)
            nested = buffer.getvalue()

        with pytest.raises(BoundaryRejectedError) as rejection:
            load_boundary(nested, filename)

        assert (rejection.value.status_code, rejection.value.code) == (
            400,
            "unreadable_geometry_file",
        )


class TestDeclaredGeojsonCrs:
    def test_a_document_with_no_crs_member_is_not_declared(self):
        assert _check_declared_geojson_crs({"type": "Polygon"}, {}) is False

    def test_nothing_to_check_is_not_declared(self):
        assert _check_declared_geojson_crs(None, {}) is False

    def test_a_declared_supported_crs_is_declared(self):
        facts = {}
        document = {"crs": {"type": "name", "properties": {"name": "EPSG:27700"}}}

        assert _check_declared_geojson_crs(document, facts) is True
        assert facts == {"crs": "EPSG:27700"}


class TestRejectionFacts:
    def test_a_conflict_names_what_each_member_declares(self):
        geojson = json.loads(geojson_bytes_of_type("Polygon", [WGS84_RING]))
        geojson["CRS"] = None
        geojson["crs"] = {"type": "name", "properties": {"name": "EPSG:3857"}}
        content = json.dumps(geojson).encode()

        with pytest.raises(BoundaryRejectedError) as rejection:
            load_boundary(content, "site.geojson")

        assert rejection.value.code == "unsupported_crs"
        assert rejection.value.facts["crs"] == "conflicting"
        assert rejection.value.facts["crs_declared"] == "null,EPSG:3857"

    def test_a_conflict_never_logs_what_the_members_hold(self):
        geojson = json.loads(geojson_bytes_of_type("Polygon", [WGS84_RING]))
        geojson["CRS"] = {"type": "name", "properties": {"name": "SECRET-SITE"}}
        geojson["crs"] = {"type": "name", "properties": {"name": "EPSG:3857"}}
        content = json.dumps(geojson).encode()

        with pytest.raises(BoundaryRejectedError) as rejection:
            load_boundary(content, "site.geojson")

        assert "SECRET-SITE" not in str(rejection.value.facts)

    def test_a_shapefile_with_no_prj_is_unknown_not_assumed_known(self):
        content = shapefile_zip(BNG_SQUARE, stem="site")

        with pytest.raises(BoundaryRejectedError) as rejection:
            load_boundary(content, "site.zip", "site.shp")

        assert rejection.value.code == "missing_crs"
        assert rejection.value.facts["crs"] == "none"
        assert rejection.value.facts["crs_assumed"] is True

    def test_facts_of_a_loaded_boundary_say_what_the_file_was(self):
        content = geojson_bytes_of_type(
            "Polygon", [[[*point, 5] for point in WGS84_RING]]
        )

        _, facts = load_boundary_with_facts(content, "site.geojson")

        assert facts["format"] == "geojson"
        # A height is dropped after the file is described, so the facts say
        # what the file held: GDAL reads a 3D GeoJSON with no crs as EPSG:4979.
        assert facts["crs"] == "EPSG:4979"
        assert facts["crs_assumed"] is True
        assert facts["has_z"] is True


class TestUndeclaredCoordinates:
    def test_projected_coordinates_with_no_crs_are_a_missing_crs(self):
        ring = [[620000, 310000], [620200, 310000], [620200, 310200], [620000, 310000]]
        content = geojson_bytes_of_type("Polygon", [ring])

        with pytest.raises(BoundaryRejectedError) as rejection:
            load_boundary(content, "site.geojson")

        assert (rejection.value.status_code, rejection.value.code) == (
            422,
            "missing_crs",
        )

    @pytest.mark.parametrize(
        "ring",
        [
            [[181.0, 52.0], [181.1, 52.0], [181.1, 52.1], [181.0, 52.0]],
            [[1.0, 91.0], [1.1, 91.0], [1.1, 91.1], [1.0, 91.0]],
        ],
        ids=["longitude-181", "latitude-91"],
    )
    def test_a_slip_in_degrees_stays_out_of_range(self, ring):
        content = geojson_bytes_of_type("Polygon", [ring])

        with pytest.raises(BoundaryRejectedError) as rejection:
            load_boundary(content, "site.geojson")

        assert (rejection.value.status_code, rejection.value.code) == (
            400,
            "coordinates_out_of_range",
        )


class TestOnlyOurOwnCodesReachTheCaller:
    def test_a_library_error_is_reported_as_unreadable_not_by_its_message(self):
        content = shapefile_zip(BNG_SQUARE, crs="EPSG:27700", stem="site")
        message = "boom from the library"

        with (
            patch(
                "app.boundary.loading.gpd.read_file", side_effect=ValueError(message)
            ),
            pytest.raises(BoundaryRejectedError) as rejection,
        ):
            load_boundary(content, "site.zip", "site.shp")

        assert rejection.value.code == "unreadable_geometry_file"
        assert message not in str(rejection.value.facts)

    def test_our_own_codes_still_pass_through(self):
        buffer = BytesIO()
        with zipfile.ZipFile(buffer, "w") as zf:
            zf.writestr("notes.txt", "no boundary here")
        content = buffer.getvalue()

        with pytest.raises(BoundaryRejectedError) as rejection:
            load_boundary(content, "site.zip")

        assert rejection.value.code == "zip_missing_shapefile"


class TestDroppingHeights:
    BNG = "EPSG:27700"

    def test_points_differing_only_in_height_become_one_vertex(self):
        """A wall's foot and top are two points in 3D but one in 2D."""
        ring = [
            [620000, 310000, 0],
            [620200, 310000, 0],
            [620200, 310000, 5],
            [620200, 310200, 5],
            [620000, 310200, 0],
            [620000, 310000, 0],
        ]
        content = geojson_bytes_of_type("Polygon", [ring], crs_name=self.BNG)

        gdf = load_boundary(content, "site.geojson")

        assert list(gdf.geometry.iloc[0].exterior.coords) == [
            (620000, 310000),
            (620200, 310000),
            (620200, 310200),
            (620000, 310200),
            (620000, 310000),
        ]

    def test_a_point_repeated_with_its_height_is_still_a_duplicate(self):
        ring = [
            [620000, 310000, 0],
            [620200, 310000, 5],
            [620200, 310000, 5],
            [620200, 310200, 5],
            [620000, 310200, 0],
            [620000, 310000, 0],
        ]
        content = geojson_bytes_of_type("Polygon", [ring], crs_name=self.BNG)

        with pytest.raises(BoundaryRejectedError) as rejection:
            load_boundary(content, "site.geojson")

        assert rejection.value.code == "duplicate_vertices"

    def test_a_ring_left_too_short_is_rejected_not_a_crash(self):
        ring = [
            [620000, 310000, 0],
            [620000, 310000, 5],
            [620200, 310000, 0],
            [620000, 310000, 0],
        ]
        content = geojson_bytes_of_type("Polygon", [ring], crs_name=self.BNG)

        with pytest.raises(BoundaryRejectedError) as rejection:
            load_boundary(content, "site.geojson")

        assert rejection.value.status_code == 400
