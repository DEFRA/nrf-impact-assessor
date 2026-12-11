"""Tests for the POST /check-boundary endpoint."""

import json
import logging
import tempfile
import zipfile
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import geopandas as gpd
import pytest
from fastapi.testclient import TestClient
from shapely.geometry import LineString, Polygon

from app.boundary.router import (
    _find_intersecting_catchments,
    _find_intersecting_edps,
    _make_response,
)
from app.boundary.validation import validate_geometry
from app.main import app
from tests.conftest import EDP_NAME
from tests.unit.api.conftest import _make_geojson_bytes


@pytest.fixture
def client():
    return TestClient(app)


def _mock_no_edp_intersections(gdf, repository):
    """Mock that returns no intersecting EDPs."""
    return []


def _mock_edp_intersections(gdf, repository):
    """Mock that returns intersecting EDPs."""
    return [
        {
            "label": "Norfolk EDP 1",
            "overlapAreaHa": 0.5,
            "overlapAreaSqm": 5000.0,
            "overlapPercentage": 25.0,
        },
        {
            "label": "Norfolk EDP 2",
            "overlapAreaHa": 0.3,
            "overlapAreaSqm": 3000.0,
            "overlapPercentage": 15.0,
        },
    ]


def _mock_no_catchments(gdf, repository):
    """Mock that returns no intersecting NN catchments."""
    return []


def _mock_catchments(gdf, repository):
    """Mock that returns two intersecting NN catchments."""
    return [
        {
            "label": "Broads SAC",
            "catchmentOverlapPercentage": 67.4,
            "catchmentId": "1042",
        },
        {
            "label": "River Wensum SAC",
            "catchmentOverlapPercentage": 32.6,
            "catchmentId": "2001",
        },
    ]


def _mock_excluded_areas(gdf, repository):
    """Mock that returns one intersecting exclusion zone."""
    return ["mid-Norfolk SSSI"]


def _post_boundary(client, filename, content, content_type="application/json"):
    """Post a file to the /check-boundary endpoint."""
    return client.post(
        "/check-boundary",
        files={"geometry_file": (filename, BytesIO(content), content_type)},
    )


def _post_boundary_file(
    client, filename, file_buf, content_type, *, boundary_filename=None
):
    """Post a file buffer to the /check-boundary endpoint."""
    data = (
        {"boundary_filename": boundary_filename}
        if boundary_filename is not None
        else None
    )
    return client.post(
        "/check-boundary",
        files={"geometry_file": (filename, file_buf, content_type)},
        data=data,
    )


def _make_geojson_bytes_of_type(geom_type: str, coordinates: list) -> bytes:
    """Create a minimal GeoJSON FeatureCollection with an arbitrary geometry type."""
    geojson = {
        "type": "FeatureCollection",
        "features": [
            {
                "type": "Feature",
                "geometry": {"type": geom_type, "coordinates": coordinates},
                "properties": {"name": "test"},
            }
        ],
    }
    return json.dumps(geojson).encode()


def _make_shapefile_zip_without_crs():
    """Create a zip containing a shapefile with no .prj (no CRS)."""
    gdf = gpd.GeoDataFrame(
        {"id": [1]},
        geometry=[Polygon([(0, 0), (1, 0), (1, 1), (0, 1)])],
        crs=None,
    )
    with tempfile.TemporaryDirectory() as tmpdir:
        shp_path = Path(tmpdir) / "no_crs.shp"
        gdf.to_file(shp_path)
        for prj in Path(tmpdir).glob("*.prj"):
            prj.unlink()

        zip_buf = BytesIO()
        with zipfile.ZipFile(zip_buf, "w") as zf:
            for f in Path(tmpdir).glob("no_crs.*"):
                zf.write(f, f.name)
        zip_buf.seek(0)
    return zip_buf


def _make_shapefile_zip_with_crs(crs: str):
    """Create a zip containing a shapefile with the given CRS."""
    gdf = gpd.GeoDataFrame(
        {"id": [1]},
        geometry=[Polygon([(0, 0), (1, 0), (1, 1), (0, 1)])],
        crs=crs,
    )
    with tempfile.TemporaryDirectory() as tmpdir:
        shp_path = Path(tmpdir) / "boundary.shp"
        gdf.to_file(shp_path)

        zip_buf = BytesIO()
        with zipfile.ZipFile(zip_buf, "w") as zf:
            for f in Path(tmpdir).glob("boundary.*"):
                zf.write(f, f.name)
        zip_buf.seek(0)
    return zip_buf


def _make_multi_shapefile_zip() -> BytesIO:
    """Create a zip containing two distinct complete shapefile bundles."""
    gdf_a = gpd.GeoDataFrame(
        {"id": [1]},
        geometry=[Polygon([(0, 0), (1, 0), (1, 1), (0, 1)])],
        crs="EPSG:4326",
    )
    gdf_b = gpd.GeoDataFrame(
        {"id": [2]},
        geometry=[Polygon([(10, 10), (11, 10), (11, 11), (10, 11)])],
        crs="EPSG:4326",
    )
    with tempfile.TemporaryDirectory() as tmpdir:
        tmp = Path(tmpdir)
        gdf_a.to_file(tmp / "alpha.shp")
        gdf_b.to_file(tmp / "zebra.shp")

        zip_buf = BytesIO()
        with zipfile.ZipFile(zip_buf, "w") as zf:
            for pattern in ("alpha.*", "zebra.*"):
                for f in tmp.glob(pattern):
                    zf.write(f, f.name)
        zip_buf.seek(0)
    return zip_buf


class TestCheckBoundaryGeoJSON:
    """Tests for POST /check-boundary with GeoJSON files."""

    @patch("app.boundary.router._find_intersecting_edps", _mock_no_edp_intersections)
    def test_valid_geojson_returns_polygon_geometry(self, client):
        response = _post_boundary(client, "boundary.geojson", _make_geojson_bytes())

        assert response.status_code == 200
        body = response.json()
        assert body["boundaryGeometryWgs84"]["type"] == "Polygon"
        assert len(body["boundaryGeometryWgs84"]["coordinates"]) >= 1

    @patch("app.boundary.router._find_intersecting_edps", _mock_no_edp_intersections)
    def test_properties_are_not_included(self, client):
        """User-supplied properties should not be present in bare geometry output."""
        response = _post_boundary(client, "boundary.geojson", _make_geojson_bytes())

        assert response.status_code == 200
        geom = response.json()["boundaryGeometryWgs84"]
        assert set(geom.keys()) == {"type", "coordinates"}

    @patch("app.boundary.router._find_intersecting_edps", _mock_no_edp_intersections)
    def test_json_extension_accepted(self, client):
        response = _post_boundary(client, "boundary.json", _make_geojson_bytes())

        assert response.status_code == 200
        assert response.json()["boundaryGeometryWgs84"]["type"] == "Polygon"

    @patch("app.boundary.router._find_intersecting_edps", _mock_no_edp_intersections)
    def test_multiple_features_returns_first_polygon(self, client):
        """When input has multiple features, only the first polygon is returned."""
        geojson = {
            "type": "FeatureCollection",
            "features": [
                {
                    "type": "Feature",
                    "geometry": {
                        "type": "Polygon",
                        "coordinates": [[[0, 0], [1, 0], [1, 1], [0, 1], [0, 0]]],
                    },
                    "properties": {"id": 1},
                },
                {
                    "type": "Feature",
                    "geometry": {
                        "type": "Polygon",
                        "coordinates": [[[2, 2], [3, 2], [3, 3], [2, 3], [2, 2]]],
                    },
                    "properties": {"id": 2},
                },
            ],
        }
        content = json.dumps(geojson).encode()
        response = _post_boundary(client, "multi.geojson", content)

        assert response.status_code == 200
        body = response.json()
        assert body["boundaryGeometryWgs84"]["type"] == "Polygon"
        assert body["boundaryGeometryOriginal"]["type"] == "Polygon"

    def test_invalid_geojson_returns_400(self, client):
        response = _post_boundary(client, "bad.geojson", b"not valid json")

        assert response.status_code == 400
        assert response.json()["error"] == "unreadable_geometry_file"

    def test_corrupt_geometry_returns_400(self, client):
        """Valid JSON with malformed/incomplete coordinates must return 400, not 500."""
        corrupt = json.dumps(
            {
                "type": "FeatureCollection",
                "features": [
                    {
                        "type": "Feature",
                        "properties": {},
                        "geometry": {"type": "Polygon"},
                    }
                ],
            }
        ).encode()
        response = _post_boundary(client, "corrupt.geojson", corrupt)

        assert response.status_code == 400
        assert response.json()["error"] == "invalid_geometry"

    def test_unsupported_format_returns_400(self, client):
        response = _post_boundary(
            client, "data.csv", b"col1,col2\n1,2", content_type="text/csv"
        )

        assert response.status_code == 400
        assert response.json()["error"] == "unsupported_file_type"

    def test_file_too_large_returns_413(self, client):
        from app.boundary.router import _max_upload_bytes

        content = b"x" * (_max_upload_bytes + 1)
        response = _post_boundary(client, "huge.geojson", content)

        assert response.status_code == 413
        assert response.json()["error"] == "file_size_too_large"

    def test_shapefile_without_crs_returns_422(self, client):
        """A .shp without a .prj has no CRS — should return 422."""
        zip_buf = _make_shapefile_zip_without_crs()
        response = _post_boundary_file(client, "no_crs.zip", zip_buf, "application/zip")

        assert response.status_code == 422
        assert response.json()["error"] == "missing_crs"

    def test_shapefile_zip_missing_companion_files_returns_400(self, client):
        """A zip with only .shp (no .dbf/.shx) should return 400."""
        zip_buf = BytesIO()
        with zipfile.ZipFile(zip_buf, "w") as zf:
            zf.writestr("boundary.shp", b"fake shapefile content")
        zip_buf.seek(0)

        response = _post_boundary_file(
            client, "incomplete.zip", zip_buf, "application/zip"
        )

        assert response.status_code == 400
        assert response.json()["error"] == "zip_missing_shapefile_parts"

    @patch("app.boundary.router._find_intersecting_edps", _mock_no_edp_intersections)
    def test_multi_shapefile_zip_uses_explicit_boundary_filename(self, client):
        """When the caller specifies a boundary_filename, that .shp is used."""
        zip_buf = _make_multi_shapefile_zip()

        response = _post_boundary_file(
            client,
            "multi.zip",
            zip_buf,
            "application/zip",
            boundary_filename="zebra.shp",
        )

        assert response.status_code == 200
        geom = response.json()["boundaryGeometryWgs84"]
        # zebra.shp was written with coordinates around (10, 10)-(11, 11);
        # alpha.shp used (0, 0)-(1, 1). Confirm we loaded zebra's geometry
        # (tolerance covers round-trip reprojection artefacts).
        xs = [pt[0] for pt in geom["coordinates"][0]]
        assert min(xs) > 9

    def test_multi_shapefile_zip_rejects_unknown_boundary_filename(self, client):
        """An unknown boundary_filename should 400 rather than fall back."""
        zip_buf = _make_multi_shapefile_zip()

        response = _post_boundary_file(
            client,
            "multi.zip",
            zip_buf,
            "application/zip",
            boundary_filename="no-such-file.shp",
        )

        assert response.status_code == 400
        assert response.json()["error"] == "boundary_file_not_found_in_zip"


class TestCheckBoundaryGeometryValidation:
    """Tests for geometry validation in POST /check-boundary."""

    def test_self_intersecting_polygon_returns_400_with_geometry(self, client):
        """A bowtie/figure-of-8 polygon should be rejected but include parsed geometry."""
        content = _make_geojson_bytes(
            coordinates=[[[0, 0], [1, 1], [1, 0], [0, 1], [0, 0]]]
        )
        response = _post_boundary(client, "self-intersecting.geojson", content)

        assert response.status_code == 400
        body = response.json()
        assert body["error"] == "self_intersecting_geometry"
        assert body["boundaryGeometryWgs84"]["type"] == "FeatureCollection"
        assert len(body["boundaryGeometryWgs84"]["features"]) == 1
        # Metadata (bounds/centre) is included so the frontend can still zoom
        # the map to the invalid boundary.
        metadata = body["boundaryMetadata"]
        assert metadata["bounds"] is not None
        # The centre must sit within the bounds. A self-intersecting polygon's
        # centroid can fall outside the shape, which centred the map on the
        # wrong area; the bounding-box midpoint always sits inside the bounds.
        bounds = metadata["bounds"]
        min_lng = bounds["bottomLeft"][0]
        max_lng = bounds["topRight"][0]
        min_lat = bounds["bottomLeft"][1]
        max_lat = bounds["topRight"][1]
        centre_lng, centre_lat = metadata["centre"]
        assert min_lng <= centre_lng <= max_lng
        assert min_lat <= centre_lat <= max_lat

    @patch("app.boundary.router._find_intersecting_edps", _mock_no_edp_intersections)
    def test_valid_polygon_passes_validation(self, client):
        """A valid polygon should pass geometry validation."""
        content = _make_geojson_bytes(
            coordinates=[[[0, 0], [1, 0], [1, 1], [0, 1], [0, 0]]]
        )
        response = _post_boundary(client, "valid.geojson", content)

        assert response.status_code == 200

    def test_polygon_with_holes_returns_400(self, client):
        """A polygon with interior rings (holes) should be rejected."""
        content = _make_geojson_bytes(
            coordinates=[
                [[0, 0], [10, 0], [10, 10], [0, 10], [0, 0]],
                [[2, 2], [2, 4], [4, 4], [4, 2], [2, 2]],
            ]
        )
        response = _post_boundary(client, "holes.geojson", content)

        assert response.status_code == 400
        body = response.json()
        assert body["error"] == "geometry_has_holes"

    def test_duplicate_consecutive_vertices_returns_400(self, client):
        """A polygon with duplicate consecutive vertices should be rejected."""
        content = _make_geojson_bytes(
            coordinates=[[[0, 0], [1, 0], [1, 0], [1, 1], [0, 1], [0, 0]]]
        )
        response = _post_boundary(client, "duplicates.geojson", content)

        assert response.status_code == 400
        body = response.json()
        assert body["error"] == "duplicate_vertices"

    def test_unclosed_ring_returns_400_with_geometry(self, client):
        """A polygon ring whose first and last coordinates differ should be
        rejected, but with the boundary still included so the frontend can
        show the user exactly what they uploaded."""
        content = _make_geojson_bytes(coordinates=[[[0, 0], [1, 0], [1, 1], [0, 1]]])
        response = _post_boundary(client, "not-closed.geojson", content)

        assert response.status_code == 400
        body = response.json()
        assert body["error"] == "unclosed_ring"

        geometry = body["boundaryGeometryWgs84"]["features"][0]["geometry"]
        exterior = geometry["coordinates"][0]
        # The preview must show the boundary as unclosed, exactly as
        # uploaded — not the ring we closed ourselves to get GDAL to parse
        # it. 4 points in, 4 points back out; first and last must differ.
        assert len(exterior) == 4
        assert exterior[0] != exterior[-1]

        assert body["boundaryMetadata"] is not None

    @patch("app.boundary.router._find_intersecting_edps", _mock_no_edp_intersections)
    def test_closed_ring_passes_validation(self, client):
        """A properly closed ring must not be rejected by the ring-closure
        pre-check."""
        content = _make_geojson_bytes(
            coordinates=[[[0, 0], [1, 0], [1, 1], [0, 1], [0, 0]]]
        )
        response = _post_boundary(client, "closed.geojson", content)

        assert response.status_code == 200

    def test_unclosed_hole_with_closed_exterior_reports_holes_not_unclosed_ring(
        self, client
    ):
        """An unclosed *interior* ring (hole) must not be misreported as
        unclosed_ring, and must not corrupt the already-closed exterior ring
        in the response — the exterior was never actually unclosed."""
        exterior = [[0, 0], [10, 0], [10, 10], [0, 10], [0, 0]]
        unclosed_hole = [[2, 2], [2, 4], [4, 4], [4, 2]]
        content = _make_geojson_bytes(coordinates=[exterior, unclosed_hole])
        response = _post_boundary(client, "unclosed-hole.geojson", content)

        assert response.status_code == 400
        body = response.json()
        assert body["error"] == "geometry_has_holes"

        geometry = body["boundaryGeometryWgs84"]["features"][0]["geometry"]
        returned_exterior = geometry["coordinates"][0]
        assert len(returned_exterior) == len(exterior)
        assert returned_exterior[0] == returned_exterior[-1]

    def test_linestring_returns_400_unsupported_geometry_type(self, client):
        """A boundary must enclose an area, so a LineString is rejected —
        even one whose first and last points coincide. A closed ring is not
        a Polygon, and the downstream area/hole checks are undefined for it."""
        content = _make_geojson_bytes_of_type(
            "LineString", [[0, 0], [1, 0], [1, 1], [0, 1], [0, 0]]
        )
        response = _post_boundary(client, "line.geojson", content)

        assert response.status_code == 400
        body = response.json()
        assert body["error"] == "unsupported_geometry_type"
        # The boundary is still echoed back so the frontend can show the user
        # what they uploaded, as it is for the other rejected geometries.
        geometry = body["boundaryGeometryWgs84"]["features"][0]["geometry"]
        assert geometry["type"] == "LineString"

    def test_linestring_validate_geometry_returns_failure_code(self):
        """The rejection lives in validate_geometry, not the endpoint."""
        gdf = gpd.GeoDataFrame(
            geometry=[LineString([(0, 0), (1, 0), (1, 1)])],
            crs="EPSG:27700",
        )

        assert validate_geometry(gdf) == "unsupported_geometry_type"

    def test_missing_crs_returns_422(self, client):
        """A shapefile with no CRS defined should return a missing_crs code."""
        zip_buf = _make_shapefile_zip_without_crs()
        response = _post_boundary_file(client, "no_crs.zip", zip_buf, "application/zip")

        assert response.status_code == 422
        assert response.json()["error"] == "missing_crs"


class TestCheckBoundaryUnsupportedCRS:
    """Tests for unsupported coordinate reference systems."""

    def test_unsupported_crs_in_geojson_returns_422(self, client):
        """GeoJSON with an unsupported CRS (e.g. Web Mercator) should be rejected."""
        content = _make_geojson_bytes(
            coordinates=[
                [
                    [0, 0],
                    [100000, 0],
                    [100000, 100000],
                    [0, 100000],
                    [0, 0],
                ]
            ],
            crs="urn:ogc:def:crs:EPSG::3857",
        )
        response = _post_boundary(client, "mercator.geojson", content)

        assert response.status_code == 422
        assert response.json()["error"] == "unsupported_crs"

    def test_unresolvable_crs_in_geojson_returns_422(self, client):
        """GeoJSON declaring a CRS that doesn't exist (e.g. a made-up EPSG
        code) should be rejected as unsupported, not silently treated as
        WGS84 and rejected by an unrelated geometry check."""
        content = _make_geojson_bytes(crs="urn:ogc:def:crs:EPSG::99999")
        response = _post_boundary(client, "unknown_crs.geojson", content)

        assert response.status_code == 422
        assert response.json()["error"] == "unsupported_crs"

    @patch("app.boundary.router._find_intersecting_edps", _mock_no_edp_intersections)
    def test_crs84_geojson_is_accepted(self, client):
        """OGC:CRS84 — the RFC 7946 canonical GeoJSON CRS — resolves fine
        via pyproj but has no EPSG mapping, so it must not be rejected by
        the declared-CRS pre-check; it should fall through to GDAL/
        ensure_crs, which normalises it to WGS84 as before."""
        content = _make_geojson_bytes(crs="urn:ogc:def:crs:OGC:1.3:CRS84")
        response = _post_boundary(client, "crs84.geojson", content)

        assert response.status_code == 200
        assert response.json()["error"] is None

    @patch("app.boundary.router._find_intersecting_edps", _mock_no_edp_intersections)
    @pytest.mark.parametrize("in_a_zip", [False, True], ids=["bare", "zipped"])
    def test_3d_wgs84_geojson_is_accepted(self, client, in_a_zip):
        """EPSG:4979 is WGS84 with a height, which is dropped, so it is judged
        as EPSG:4326 whether the GeoJSON comes on its own or in a zip."""
        content = _make_geojson_bytes(
            coordinates=[[[*point, 0.0] for point in _WGS84_SQUARE]],
            crs="urn:ogc:def:crs:EPSG::4979",
        )
        if in_a_zip:
            response = _post_boundary_file(
                client,
                "site.zip",
                _zip_of({"site.geojson": content}),
                "application/zip",
            )
        else:
            response = _post_boundary(client, "site.geojson", content)

        assert response.status_code == 200
        ring = response.json()["boundaryGeometryWgs84"]["coordinates"][0]
        assert all(len(point) == 2 for point in ring)

    @patch("app.boundary.router._find_intersecting_edps", _mock_no_edp_intersections)
    def test_3d_crs84_geojson_is_accepted(self, client):
        """Without its height OGC:CRS84h is OGC:CRS84, which is accepted."""
        content = _make_geojson_bytes(
            coordinates=[[[*point, 0.0] for point in _WGS84_SQUARE]],
            crs="urn:ogc:def:crs:OGC::CRS84h",
        )
        response = _post_boundary(client, "site.geojson", content)

        assert response.status_code == 200
        ring = response.json()["boundaryGeometryWgs84"]["coordinates"][0]
        assert ring[0] == pytest.approx(_WGS84_SQUARE[0])

    def test_3d_crs84_out_of_range_longitude_returns_400(self, client):
        content = _make_geojson_bytes(
            coordinates=[[[181, 0, 0], [182, 0, 0], [182, 1, 0], [181, 0, 0]]],
            crs="urn:ogc:def:crs:OGC::CRS84h",
        )
        response = _post_boundary(client, "site.geojson", content)

        assert response.status_code == 400
        assert response.json()["error"] == "coordinates_out_of_range"

    @pytest.mark.parametrize(
        "crs",
        ["urn:ogc:def:crs:EPSG::3857", "urn:ogc:def:crs:EPSG::99999"],
        ids=["unsupported", "unresolvable"],
    )
    def test_unsupported_crs_in_zipped_geojson_returns_422(self, client, crs):
        content = _make_geojson_bytes(crs=crs)
        response = _post_boundary_file(
            client, "site.zip", _zip_of({"site.geojson": content}), "application/zip"
        )

        assert response.status_code == 422
        assert response.json()["error"] == "unsupported_crs"

    @pytest.mark.parametrize(
        "crs_member",
        [
            {"CRS": {"type": "name", "properties": {"name": "EPSG:99999"}}},
            {"Crs": {"TYPE": "Name", "Properties": {"NAME": "EPSG:99999"}}},
        ],
        ids=["uppercase-member", "mixed-case-keys"],
    )
    def test_unresolvable_crs_in_any_form_returns_422(self, client, crs_member):
        """GDAL reads these as WGS84 when it cannot resolve the name, so the
        loader must reject them itself."""
        geojson = json.loads(_make_geojson_bytes())
        geojson.update(crs_member)
        response = _post_boundary(client, "site.geojson", json.dumps(geojson).encode())

        assert response.status_code == 422
        assert response.json()["error"] == "unsupported_crs"

    @pytest.mark.parametrize(
        "crs_members",
        [
            {
                "CRS": None,
                "crs": {"type": "name", "properties": {"name": "EPSG:3857"}},
            },
            {
                "crs": {
                    "type": "name",
                    "properties": {"name": "EPSG:4326", "NAME": "EPSG:3857"},
                }
            },
        ],
        ids=["null-before-declared", "conflicting-names"],
    )
    @pytest.mark.parametrize("in_a_zip", [False, True], ids=["bare", "zipped"])
    def test_conflicting_case_variants_return_422(self, client, crs_members, in_a_zip):
        """A declared CRS must not be hidden behind a case variant of its key."""
        geojson = json.loads(_make_geojson_bytes())
        geojson.pop("crs", None)
        geojson.update(crs_members)
        content = json.dumps(geojson).encode()
        if in_a_zip:
            response = _post_boundary_file(
                client,
                "site.zip",
                _zip_of({"site.geojson": content}),
                "application/zip",
            )
        else:
            response = _post_boundary(client, "site.geojson", content)

        assert response.status_code == 422
        assert response.json()["error"] == "unsupported_crs"

    def test_matching_case_variants_are_read_as_declared(self, client):
        """Case variants that agree are no conflict: the CRS they name is read,
        so projected coordinates outside England fail the range check."""
        geojson = json.loads(
            _make_geojson_bytes(
                coordinates=[
                    [
                        [900000, 100000],
                        [900100, 100000],
                        [900100, 100100],
                        [900000, 100000],
                    ]
                ]
            )
        )
        declared = {"type": "name", "properties": {"name": "EPSG:27700"}}
        geojson["crs"] = declared
        geojson["CRS"] = declared
        response = _post_boundary(client, "site.geojson", json.dumps(geojson).encode())

        assert response.status_code == 400
        assert response.json()["error"] == "coordinates_out_of_range"

    def test_unsupported_legacy_epsg_declaration_returns_422(self, client):
        geojson = json.loads(_make_geojson_bytes())
        geojson["crs"] = {"type": "EPSG", "properties": {"code": 3857}}
        response = _post_boundary(client, "site.geojson", json.dumps(geojson).encode())

        assert response.status_code == 422
        assert response.json()["error"] == "unsupported_crs"

    @pytest.mark.parametrize("in_a_zip", [False, True], ids=["bare", "zipped"])
    def test_a_number_too_long_to_parse_is_unreadable(self, client, in_a_zip):
        """Python's own message must not become the error code."""
        content = _make_geojson_bytes().replace(
            b'"name": "test"', b'"name": ' + b"9" * 5000
        )
        if in_a_zip:
            response = _post_boundary_file(
                client,
                "site.zip",
                _zip_of({"site.geojson": content}),
                "application/zip",
            )
        else:
            response = _post_boundary(client, "site.geojson", content)

        assert response.status_code == 400
        assert response.json()["error"] == "unreadable_geometry_file"

    def test_undecodable_geojson_content_returns_400(self, client):
        """Content that isn't valid UTF-8 must fall through to the existing
        unreadable_geometry_file handling rather than raising an unhandled
        UnicodeDecodeError out of the declared-CRS pre-check."""
        response = _post_boundary(client, "bad_encoding.geojson", b"\xff")

        assert response.status_code == 400
        assert response.json()["error"] == "unreadable_geometry_file"

    def test_unsupported_crs_in_shapefile_returns_422(self, client):
        """Shapefile with an unsupported CRS should be rejected."""
        zip_buf = _make_shapefile_zip_with_crs("EPSG:3857")
        response = _post_boundary_file(
            client, "mercator.zip", zip_buf, "application/zip"
        )

        assert response.status_code == 422
        assert response.json()["error"] == "unsupported_crs"

    def test_unrecognised_crs_in_shapefile_returns_422(self, client):
        """Shapefile with a corrupted/unrecognised .prj should return 422."""
        gdf = gpd.GeoDataFrame(
            {"id": [1]},
            geometry=[Polygon([(0, 0), (1, 0), (1, 1), (0, 1)])],
            crs="EPSG:27700",
        )
        with tempfile.TemporaryDirectory() as tmpdir:
            shp_path = Path(tmpdir) / "bad_crs.shp"
            gdf.to_file(shp_path)
            prj_path = Path(tmpdir) / "bad_crs.prj"
            prj_path.write_text("GARBAGE_NOT_A_REAL_CRS")

            zip_buf = BytesIO()
            with zipfile.ZipFile(zip_buf, "w") as zf:
                for f in Path(tmpdir).glob("bad_crs.*"):
                    zf.write(f, f.name)
            zip_buf.seek(0)

        response = _post_boundary_file(
            client, "bad_crs.zip", zip_buf, "application/zip"
        )

        assert response.status_code in (400, 422)
        error = response.json()["error"]
        assert (
            "coordinate" in error.lower()
            or "crs" in error.lower()
            or "read" in error.lower()
        )


class TestCheckBoundaryCoordinateRange:
    """Tests for out-of-range coordinate rejection.

    Regression coverage for a real crash: a garbled/unprojected coordinate
    (e.g. off by several orders of magnitude) passed geometry validation
    unnoticed and only surfaced later, when reprojecting to WGS84 for the
    response overflowed to `inf` and crashed JSON serialisation.
    """

    def test_wgs84_out_of_range_longitude_returns_400(self, client):
        """A declared-WGS84 polygon with a longitude outside [-180, 180] is
        rejected before any reprojection is attempted."""
        content = _make_geojson_bytes(
            coordinates=[[[181, 0], [182, 0], [182, 1], [181, 1], [181, 0]]],
            crs="urn:ogc:def:crs:EPSG::4326",
        )
        response = _post_boundary(client, "out-of-range-lon.geojson", content)

        assert response.status_code == 400
        assert response.json()["error"] == "coordinates_out_of_range"

    def test_wgs84_out_of_range_latitude_returns_400(self, client):
        """A declared-WGS84 polygon with a latitude outside [-90, 90] is
        rejected before any reprojection is attempted."""
        content = _make_geojson_bytes(
            coordinates=[[[0, 91], [1, 91], [1, 92], [0, 92], [0, 91]]],
            crs="urn:ogc:def:crs:EPSG::4326",
        )
        response = _post_boundary(client, "out-of-range-lat.geojson", content)

        assert response.status_code == 400
        assert response.json()["error"] == "coordinates_out_of_range"

    def test_bng_out_of_range_coordinates_returns_400(self, client):
        """A declared-BNG polygon with astronomically large eastings/
        northings is rejected with a clean 400, not left to crash the
        WGS84 reprojection step with an `inf` value."""
        content = _make_geojson_bytes(
            coordinates=[
                [
                    [99999999, 99999999],
                    [99999999.1, 99999999],
                    [99999999.1, 99999999.1],
                    [99999999, 99999999],
                ]
            ],
            crs="urn:ogc:def:crs:EPSG::27700",
        )
        response = _post_boundary(client, "out-of-range-bng.geojson", content)

        assert response.status_code == 400
        assert response.json()["error"] == "coordinates_out_of_range"

    def test_bng_coordinates_without_a_crs_return_missing_crs(self, client):
        """GeoJSON with no `crs` member is read as WGS84, as RFC 7946 says. BNG
        eastings and northings then land far outside WGS84's range, and the
        real fault is the undeclared CRS, not where the boundary lies."""
        content = _make_geojson_bytes(coordinates=_BNG_COORDINATES)
        response = _post_boundary(client, "bng-no-crs.geojson", content)

        assert response.status_code == 422
        assert response.json()["error"] == "missing_crs"

    def test_bng_coordinates_without_a_crs_in_a_zip_return_missing_crs(self, client):
        zip_buf = _zip_of(
            {"site.geojson": _make_geojson_bytes(coordinates=_BNG_COORDINATES)}
        )
        response = _post_boundary_file(
            client,
            "site.zip",
            zip_buf,
            "application/zip",
            boundary_filename="site.geojson",
        )

        assert response.status_code == 422
        assert response.json()["error"] == "missing_crs"

    @pytest.mark.parametrize(
        ("crs_type", "code"),
        [("EPSG", 4326), ("EPSG", "4326"), ("epsg", 4326)],
        ids=["number", "string", "lowercase-type"],
    )
    def test_legacy_epsg_declaration_counts_as_a_known_crs(
        self, client, crs_type, code
    ):
        """GDAL honours the older {"type": "EPSG"} form of the crs member, so
        out-of-range coordinates under it are out of range, not undeclared."""
        geojson = json.loads(
            _make_geojson_bytes(
                coordinates=[[[181, 0], [182, 0], [182, 1], [181, 1], [181, 0]]]
            )
        )
        geojson["crs"] = {"type": crs_type, "properties": {"code": code}}
        response = _post_boundary(client, "site.geojson", json.dumps(geojson).encode())

        assert response.status_code == 400
        assert response.json()["error"] == "coordinates_out_of_range"

    @pytest.mark.parametrize(
        "crs_member",
        [
            {"CRS": {"type": "name", "properties": {"name": "EPSG:27700"}}},
            {"crs": {"type": "EPSG", "properties": {"code": 27700.0}}},
        ],
        ids=["uppercase-member", "float-code"],
    )
    def test_a_crs_gdal_reads_counts_as_known(self, client, crs_member):
        """GDAL reads more forms of the crs member than the loader parses, so
        a projected CRS that GDAL resolved was declared, whatever its form."""
        geojson = json.loads(
            _make_geojson_bytes(
                coordinates=[
                    [
                        [900000, 100000],
                        [900100, 100000],
                        [900100, 100100],
                        [900000, 100000],
                    ]
                ]
            )
        )
        geojson.update(crs_member)
        response = _post_boundary(client, "site.geojson", json.dumps(geojson).encode())

        assert response.status_code == 400
        assert response.json()["error"] == "coordinates_out_of_range"

    @pytest.mark.parametrize(
        "crs_member",
        [
            {"CRS": {"type": "name", "properties": {"name": "EPSG:4326"}}},
            {"Crs": {"TYPE": "Name", "Properties": {"NAME": "EPSG:4326"}}},
            {"crs": {"type": "EPSG", "properties": {"code": 4326.0}}},
        ],
        ids=["uppercase-member", "mixed-case-keys", "float-code"],
    )
    def test_wgs84_declared_in_any_form_gdal_reads_counts_as_known(
        self, client, crs_member
    ):
        """GDAL gives EPSG:4326 whether WGS84 was declared or assumed, so the
        loader must read each form of the declaration that GDAL does."""
        geojson = json.loads(
            _make_geojson_bytes(
                coordinates=[[[181, 0], [182, 0], [182, 1], [181, 1], [181, 0]]]
            )
        )
        geojson.update(crs_member)
        response = _post_boundary(client, "site.geojson", json.dumps(geojson).encode())

        assert response.status_code == 400
        assert response.json()["error"] == "coordinates_out_of_range"

    def test_kml_out_of_range_longitude_returns_400(self, client):
        """KML is always WGS84, so its CRS is known and an out-of-range
        longitude is reported as such."""
        kml = (
            b'<?xml version="1.0" encoding="UTF-8"?>'
            b'<kml xmlns="http://www.opengis.net/kml/2.2"><Placemark><Polygon>'
            b"<outerBoundaryIs><LinearRing><coordinates>"
            b"181,0 182,0 182,1 181,1 181,0"
            b"</coordinates></LinearRing></outerBoundaryIs>"
            b"</Polygon></Placemark></kml>"
        )
        response = _post_boundary(
            client, "site.kml", kml, "application/vnd.google-earth.kml+xml"
        )

        assert response.status_code == 400
        assert response.json()["error"] == "coordinates_out_of_range"

    @patch("app.boundary.router._find_intersecting_edps", _mock_no_edp_intersections)
    def test_bng_coordinates_within_england_pass(self, client):
        """A BNG polygon comfortably within England's extent must not be
        rejected by the range check."""
        content = _make_geojson_bytes(
            coordinates=_BNG_COORDINATES, crs="urn:ogc:def:crs:EPSG::27700"
        )
        response = _post_boundary(client, "valid-bng.geojson", content)

        assert response.status_code == 200

    @patch("app.boundary.router._find_intersecting_edps", _mock_no_edp_intersections)
    def test_bng_northing_beyond_england_but_within_great_britain_passes(self, client):
        """The BNG range covers all of Great Britain (northing up to
        1,300,000), not just England — a northing beyond England's own
        extent (~656,000 at the Scottish border) must still be accepted."""
        content = _make_geojson_bytes(
            coordinates=[
                [
                    [300000, 900000],
                    [300100, 900000],
                    [300100, 900100],
                    [300000, 900100],
                    [300000, 900000],
                ]
            ],
            crs="urn:ogc:def:crs:EPSG::27700",
        )
        response = _post_boundary(client, "scotland-bng.geojson", content)

        assert response.status_code == 200


_BNG_COORDINATES = [
    [
        [400000, 100000],
        [400100, 100000],
        [400100, 100100],
        [400000, 100100],
        [400000, 100000],
    ]
]


class TestCheckBoundaryProjection:
    """Tests for output projection."""

    @patch("app.boundary.router._find_intersecting_edps", _mock_no_edp_intersections)
    def test_bng_input_reprojected_to_wgs84(self, client):
        """BNG input geometry should be reprojected to WGS84 in boundaryGeometryWgs84."""
        content = _make_geojson_bytes(
            coordinates=_BNG_COORDINATES,
            crs="urn:ogc:def:crs:EPSG::27700",
        )
        response = _post_boundary(client, "boundary.geojson", content)

        assert response.status_code == 200
        body = response.json()
        coords = body["boundaryGeometryWgs84"]["coordinates"][0]
        for lng, lat in coords:
            assert -180 <= lng <= 180, f"longitude {lng} out of WGS84 range"
            assert -90 <= lat <= 90, f"latitude {lat} out of WGS84 range"

    @patch("app.boundary.router._find_intersecting_edps", _mock_no_edp_intersections)
    def test_original_geometry_preserves_input_crs(self, client):
        """boundaryGeometryOriginal should keep the input CRS (BNG)."""
        content = _make_geojson_bytes(
            coordinates=_BNG_COORDINATES,
            crs="urn:ogc:def:crs:EPSG::27700",
        )
        response = _post_boundary(client, "boundary.geojson", content)

        assert response.status_code == 200
        body = response.json()
        original = body["boundaryGeometryOriginal"]
        assert original["type"] == "Polygon"
        coords = original["coordinates"][0]
        for e, n in coords:
            assert abs(e) > 180 or abs(n) > 180, "Expected BNG coordinates"
        assert original["crs"]["type"] == "name"
        assert "27700" in original["crs"]["properties"]["name"]


class TestCheckBoundaryEdpIntersection:
    """Tests for EDP intersection logic in the response."""

    @patch("app.boundary.router._find_intersecting_edps", _mock_no_edp_intersections)
    def test_no_intersections_returns_empty_list(self, client):
        response = _post_boundary(client, "boundary.geojson", _make_geojson_bytes())

        assert response.status_code == 200
        body = response.json()
        assert body["intersectingEdps"] == []

    @patch("app.boundary.router._find_intersecting_edps", _mock_edp_intersections)
    def test_intersections_returns_edp_details(self, client):
        response = _post_boundary(client, "boundary.geojson", _make_geojson_bytes())

        assert response.status_code == 200
        body = response.json()
        assert len(body["intersectingEdps"]) == 2
        assert body["intersectingEdps"][0]["label"] == "Norfolk EDP 1"
        assert body["intersectingEdps"][1]["label"] == "Norfolk EDP 2"
        assert body["intersectingEdps"][0]["overlapAreaHa"] == pytest.approx(0.5)
        assert body["intersectingEdps"][0]["overlapPercentage"] == pytest.approx(25.0)

    @patch("app.boundary.router._find_intersecting_edps", _mock_edp_intersections)
    def test_intersections_omit_geometry(self, client):
        """The EDP and intersection polygons are not part of the payload."""
        response = _post_boundary(client, "boundary.geojson", _make_geojson_bytes())

        assert set(response.json()["intersectingEdps"][0]) == {
            "label",
            "overlapAreaHa",
            "overlapAreaSqm",
            "overlapPercentage",
            "catchments",
        }

    @patch("app.boundary.router._find_intersecting_edps", _mock_edp_intersections)
    def test_response_contains_all_expected_keys(self, client):
        response = _post_boundary(client, "boundary.geojson", _make_geojson_bytes())

        assert response.status_code == 200
        body = response.json()
        assert set(body.keys()) == {
            "boundaryGeometryOriginal",
            "boundaryGeometryWgs84",
            "intersectingEdps",
            "intersectingExcludedAreas",
            "boundaryMetadata",
            "error",
        }
        assert body["error"] is None
        assert body["boundaryMetadata"] is not None
        assert set(body["boundaryMetadata"].keys()) == {
            "area",
            "perimeter",
            "centre",
            "bounds",
        }

    def test_error_responses_include_excluded_areas_key(self, client):
        """The field is present on every path, so consumers never null-check."""
        response = _post_boundary(client, "boundary.txt", b"not a geometry")

        assert response.status_code == 400
        assert response.json()["intersectingExcludedAreas"] == []


class TestCheckBoundaryCrossingEdpEdge:
    """The whole boundary must lie inside the EDP area to be eligible.

    A boundary that crosses the EDP's outer edge reports no EDPs, so it reads
    exactly like one entirely outside the EDP and consumers route it to the
    not-in-EDP page.
    """

    @patch("app.boundary.router._is_within_edp", return_value=False)
    @patch("app.boundary.router._find_intersecting_edps", _mock_edp_intersections)
    def test_boundary_crossing_the_edp_edge_reports_no_edps(self, mock_within, client):
        response = _post_boundary(client, "boundary.geojson", _make_geojson_bytes())

        assert response.status_code == 200
        body = response.json()
        assert body["error"] is None
        assert body["intersectingEdps"] == []

    @patch("app.boundary.router._find_intersecting_catchments")
    @patch("app.boundary.router._is_within_edp", return_value=False)
    @patch("app.boundary.router._find_intersecting_edps", _mock_edp_intersections)
    def test_boundary_crossing_the_edp_edge_skips_the_catchment_query(
        self, mock_within, mock_catchments, client
    ):
        _post_boundary(client, "boundary.geojson", _make_geojson_bytes())

        mock_catchments.assert_not_called()

    @patch(
        "app.boundary.router._find_intersecting_excluded_areas", _mock_excluded_areas
    )
    @patch("app.boundary.router._is_within_edp", return_value=False)
    @patch("app.boundary.router._find_intersecting_edps", _mock_edp_intersections)
    def test_excluded_boundary_crossing_the_edp_edge_keeps_its_edps(
        self, mock_within, client
    ):
        """The excluded-area page reads the first EDP and its catchments for
        analytics, so an excluded boundary keeps them. The exclusion list
        already makes it ineligible."""
        response = _post_boundary(client, "boundary.geojson", _make_geojson_bytes())

        body = response.json()
        assert body["intersectingExcludedAreas"] == ["mid-Norfolk SSSI"]
        assert len(body["intersectingEdps"]) == 2

    @patch(
        "app.boundary.router._find_intersecting_excluded_areas", _mock_excluded_areas
    )
    @patch("app.boundary.router._is_within_edp")
    @patch("app.boundary.router._find_intersecting_edps", _mock_edp_intersections)
    def test_excluded_boundary_skips_the_within_edp_query(self, mock_within, client):
        """The exclusion already decides the outcome, so the costlier
        within-EDP query is not run."""
        _post_boundary(client, "boundary.geojson", _make_geojson_bytes())

        mock_within.assert_not_called()


class TestFindIntersectingEdpsMapping:
    """Regression tests for the row -> dict mapping in _find_intersecting_edps.

    The other tests mock the whole function, so they cannot catch a schema
    drift in the EDP boundary attribute keys. These exercise the real mapping
    against a stubbed repository session.
    """

    def _make_row(self, attributes):
        return SimpleNamespace(
            attributes=attributes,
            intersection_area_sqm=5000.0,
        )

    def _run(self, rows):
        session = MagicMock()
        session.execute.return_value.fetchall.return_value = rows
        repository = MagicMock()
        repository.session.return_value.__enter__.return_value = session

        gdf = gpd.GeoDataFrame(
            geometry=[Polygon([(0, 0), (0, 100), (100, 100), (100, 0)])],
            crs="EPSG:27700",
        )
        return _find_intersecting_edps(gdf, repository)

    def test_label_comes_from_edp_name(self):
        rows = [
            self._make_row(
                {
                    "OBJECTID": 2,
                    "EDP_Area": "Norfolk",
                    "EDP_Name": EDP_NAME,
                }
            )
        ]

        results = self._run(rows)

        assert len(results) == 1
        assert results[0]["label"] == EDP_NAME

    def test_missing_attributes_map_to_none(self):
        results = self._run([self._make_row(None)])

        assert results[0]["label"] is None


class TestCheckBoundaryExcludedAreas:
    """An exclusion-zone overlap makes the boundary ineligible for the EDP.

    The zones are clipped SSSI extents lying inside the EDP boundary, so an
    excluded boundary does intersect the EDP and the overlap is reported.
    Ineligibility is carried by intersectingExcludedAreas, which consumers
    check before intersectingEdps.
    """

    @patch(
        "app.boundary.router._find_intersecting_excluded_areas", _mock_excluded_areas
    )
    @patch("app.boundary.router._find_intersecting_edps", _mock_edp_intersections)
    def test_exclusion_hit_returns_names(self, client):
        response = _post_boundary(client, "boundary.geojson", _make_geojson_bytes())

        assert response.status_code == 200
        body = response.json()
        assert body["error"] is None
        assert body["intersectingExcludedAreas"] == ["mid-Norfolk SSSI"]
        assert body["boundaryMetadata"] is not None
        assert body["boundaryGeometryWgs84"] is not None

    @patch(
        "app.boundary.router._find_intersecting_excluded_areas", _mock_excluded_areas
    )
    @patch("app.boundary.router._find_intersecting_edps", _mock_edp_intersections)
    def test_exclusion_hit_still_reports_the_edp_overlap(self, client):
        """The zones sit inside the EDP, so an empty list here would be a
        geometric falsehood. Eligibility is the exclusion list's job."""
        response = _post_boundary(client, "boundary.geojson", _make_geojson_bytes())

        body = response.json()
        assert body["intersectingExcludedAreas"] == ["mid-Norfolk SSSI"]
        assert len(body["intersectingEdps"]) == 2

    @patch(
        "app.boundary.router._find_intersecting_excluded_areas", _mock_excluded_areas
    )
    @patch("app.boundary.router._find_intersecting_edps")
    def test_exclusion_hit_still_runs_the_edp_query(self, mock_find_edps, client):
        mock_find_edps.return_value = []
        response = _post_boundary(client, "boundary.geojson", _make_geojson_bytes())

        assert response.status_code == 200
        mock_find_edps.assert_called_once()

    @patch("app.boundary.router._find_intersecting_edps", _mock_edp_intersections)
    def test_no_exclusion_hit_keeps_the_edp_path(self, client):
        """With no exclusion overlap the endpoint behaves exactly as before.

        The autouse _no_excluded_areas fixture supplies the empty result.
        """
        response = _post_boundary(client, "boundary.geojson", _make_geojson_bytes())

        assert response.status_code == 200
        body = response.json()
        assert body["intersectingExcludedAreas"] == []
        assert len(body["intersectingEdps"]) == 2


class TestCatchmentWireContract:
    """The response is validated through CheckBoundaryResponse by hand, so a
    field missing from the wire model is dropped silently. These go through
    _make_response rather than asserting on the query result, which is where
    catchmentId was lost once already."""

    def _catchments_in_response(self, catchment):
        response = _make_response(
            200,
            intersecting_edps=[
                {
                    "label": "Norfolk EDP",
                    "overlapAreaHa": 1.0,
                    "overlapAreaSqm": 10000.0,
                    "overlapPercentage": 100.0,
                    "catchments": [catchment],
                }
            ],
        )
        return json.loads(response.body)["intersectingEdps"][0]["catchments"][0]

    def test_catchment_id_survives_the_wire_model(self):
        got = self._catchments_in_response(
            {
                "label": "Broads SAC",
                "catchmentOverlapPercentage": 67.4,
                "catchmentId": "1042",
            }
        )

        assert got["catchmentId"] == "1042"

    def test_a_catchment_without_an_id_serialises_as_null(self):
        got = self._catchments_in_response(
            {"label": "Broads SAC", "catchmentOverlapPercentage": 67.4}
        )

        assert got["catchmentId"] is None


class TestFindIntersectingCatchmentsMapping:
    """Regression tests for the row -> dict mapping in
    _find_intersecting_catchments.

    Endpoint tests mock the whole function, so they cannot catch a drift in
    the percentage basis or the label handling. These exercise the real
    mapping against a stubbed repository session.
    """

    def _make_row(self, label, overlap_area_sqm, catchment_id=None):
        return SimpleNamespace(
            label=label,
            overlap_area_sqm=overlap_area_sqm,
            catchment_id=catchment_id,
        )

    def _run(self, rows):
        session = MagicMock()
        session.execute.return_value.fetchall.return_value = rows
        repository = MagicMock()
        repository.session.return_value.__enter__.return_value = session

        # 100m x 100m == 10,000 m^2, so an overlap in m^2 maps to a
        # percentage by dividing by 100.
        gdf = gpd.GeoDataFrame(
            geometry=[Polygon([(0, 0), (0, 100), (100, 100), (100, 0)])],
            crs="EPSG:27700",
        )
        return _find_intersecting_catchments(gdf, repository)

    def test_percentage_is_the_share_of_the_boundary(self):
        results = self._run([self._make_row("Broads SAC", 6740.0)])

        assert results == [
            {
                "label": "Broads SAC",
                "catchmentOverlapPercentage": 67.4,
                "catchmentId": None,
            }
        ]

    def test_a_boundary_split_across_two_catchments_reports_both_shares(self):
        rows = [
            self._make_row("Broads SAC", 6740.0),
            self._make_row("River Wensum SAC", 3260.0),
        ]

        results = self._run(rows)

        assert results == [
            {
                "label": "Broads SAC",
                "catchmentOverlapPercentage": 67.4,
                "catchmentId": None,
            },
            {
                "label": "River Wensum SAC",
                "catchmentOverlapPercentage": 32.6,
                "catchmentId": None,
            },
        ]

    def test_percentage_is_rounded_to_two_decimal_places(self):
        """Matches the rounding of the sibling EDP overlapPercentage."""
        results = self._run([self._make_row("Broads SAC", 1234.5678)])

        assert results[0]["catchmentOverlapPercentage"] == 12.35

    def test_shares_need_not_sum_to_one_hundred(self):
        """Part of a boundary can sit outside every catchment. That is signal,
        not something to normalise away."""
        results = self._run([self._make_row("Broads SAC", 2500.0)])

        assert results[0]["catchmentOverlapPercentage"] == 25.0

    def test_the_catchment_id_is_passed_through(self):
        results = self._run([self._make_row("Broads SAC", 6740.0, "1042")])

        assert results[0]["catchmentId"] == "1042"

    def test_rows_are_sorted_by_label(self):
        rows = [
            self._make_row("River Wensum SAC", 3260.0),
            self._make_row("Broads SAC", 6740.0),
        ]

        results = self._run(rows)

        assert [r["label"] for r in results] == ["Broads SAC", "River Wensum SAC"]

    def test_unnamed_catchments_are_dropped(self):
        """Nothing gates on this list, so a nameless catchment is noise rather
        than the fail-open risk an unnamed exclusion zone would be."""
        rows = [
            self._make_row(None, 2000.0),
            self._make_row("   ", 1000.0),
            self._make_row("Broads SAC", 6740.0),
        ]

        results = self._run(rows)

        assert [r["label"] for r in results] == ["Broads SAC"]

    def test_null_overlap_area_maps_to_zero(self):
        results = self._run([self._make_row("Broads SAC", None)])

        assert results[0]["catchmentOverlapPercentage"] == 0.0


class TestCheckBoundaryCatchments:
    """Each intersecting EDP carries the NN catchments the boundary falls in."""

    @patch("app.boundary.router._find_intersecting_edps", _mock_edp_intersections)
    @patch("app.boundary.router._find_intersecting_catchments", _mock_catchments)
    def test_every_edp_entry_carries_the_catchments(self, client):
        response = _post_boundary(client, "boundary.geojson", _make_geojson_bytes())

        assert response.status_code == 200
        edps = response.json()["intersectingEdps"]
        assert len(edps) == 2
        for edp in edps:
            assert edp["catchments"] == [
                {
                    "label": "Broads SAC",
                    "catchmentOverlapPercentage": 67.4,
                    "catchmentId": "1042",
                },
                {
                    "label": "River Wensum SAC",
                    "catchmentOverlapPercentage": 32.6,
                    "catchmentId": "2001",
                },
            ]

    @patch("app.boundary.router._find_intersecting_edps", _mock_edp_intersections)
    @patch("app.boundary.router._find_intersecting_catchments", _mock_catchments)
    def test_existing_edp_keys_are_untouched(self, client):
        """The field is additive; consumers reading the old keys keep working."""
        response = _post_boundary(client, "boundary.geojson", _make_geojson_bytes())

        edp = response.json()["intersectingEdps"][0]
        assert edp["label"] == "Norfolk EDP 1"
        assert edp["overlapAreaHa"] == 0.5
        assert edp["overlapAreaSqm"] == 5000.0
        assert edp["overlapPercentage"] == 25.0

    @patch("app.boundary.router._find_intersecting_edps", _mock_no_edp_intersections)
    @patch("app.boundary.router._find_intersecting_catchments")
    def test_no_edp_hit_skips_the_catchment_query(self, mock_find_catchments, client):
        """With no EDP to attach them to, the catchments are not worth a query."""
        response = _post_boundary(client, "boundary.geojson", _make_geojson_bytes())

        assert response.status_code == 200
        mock_find_catchments.assert_not_called()

    @patch(
        "app.boundary.router._find_intersecting_excluded_areas", _mock_excluded_areas
    )
    @patch("app.boundary.router._find_intersecting_edps", _mock_edp_intersections)
    @patch("app.boundary.router._find_intersecting_catchments", _mock_catchments)
    def test_an_excluded_boundary_still_reports_its_catchments(self, client):
        """The EDP overlap is reported for an excluded boundary, so the
        catchments ride along on it and reach the HRA route."""
        response = _post_boundary(client, "boundary.geojson", _make_geojson_bytes())

        assert response.status_code == 200
        body = response.json()
        assert body["intersectingExcludedAreas"] == ["mid-Norfolk SSSI"]
        assert body["intersectingEdps"][0]["catchments"] == [
            {
                "label": "Broads SAC",
                "catchmentOverlapPercentage": 67.4,
                "catchmentId": "1042",
            },
            {
                "label": "River Wensum SAC",
                "catchmentOverlapPercentage": 32.6,
                "catchmentId": "2001",
            },
        ]

    @patch("app.boundary.router._find_intersecting_edps", _mock_edp_intersections)
    @patch("app.boundary.router._find_intersecting_catchments", _mock_no_catchments)
    def test_edp_hit_with_no_catchments_returns_an_empty_list(self, client):
        """The key is present on every EDP entry, so consumers never
        key-check."""
        response = _post_boundary(client, "boundary.geojson", _make_geojson_bytes())

        for edp in response.json()["intersectingEdps"]:
            assert edp["catchments"] == []


_WGS84_SQUARE = [
    [1.0, 52.0],
    [1.001, 52.0],
    [1.001, 52.001],
    [1.0, 52.001],
    [1.0, 52.0],
]
_GEOJSON_SQUARE = json.dumps({"type": "Polygon", "coordinates": [_WGS84_SQUARE]})
_KML_SQUARE = (
    b'<?xml version="1.0"?><kml xmlns="http://www.opengis.net/kml/2.2"><Document>'
    b"<Placemark><Polygon><outerBoundaryIs><LinearRing><coordinates>"
    b"1.0,52.0 1.001,52.0 1.001,52.001 1.0,52.001 1.0,52.0"
    b"</coordinates></LinearRing></outerBoundaryIs></Polygon></Placemark>"
    b"</Document></kml>"
)
_KML_SQUARE_WITH_HEIGHTS = (
    b'<?xml version="1.0"?><kml xmlns="http://www.opengis.net/kml/2.2"><Document>'
    b"<Placemark><Polygon><outerBoundaryIs><LinearRing><coordinates>"
    b"1.0,52.0,0 1.001,52.0,0 1.001,52.001,0 1.0,52.001,0 1.0,52.0,0"
    b"</coordinates></LinearRing></outerBoundaryIs></Polygon></Placemark>"
    b"</Document></kml>"
)


def _zip_of(entries: dict[str, str | bytes]) -> BytesIO:
    zip_buf = BytesIO()
    with zipfile.ZipFile(zip_buf, "w") as zf:
        for name, content in entries.items():
            zf.writestr(name, content)
    zip_buf.seek(0)
    return zip_buf


class TestUnusualGeoJson:
    def test_empty_polygon_is_rejected_rather_than_crashing(self, client):
        response = client.post(
            "/check-boundary",
            files={
                "geometry_file": (
                    "site.geojson",
                    json.dumps({"type": "Polygon", "coordinates": []}),
                )
            },
        )

        assert response.status_code == 400
        assert response.json()["error"] == "no_polygon_found"

    def test_empty_multipolygon_is_reported_by_its_type(self, client):
        response = client.post(
            "/check-boundary",
            files={
                "geometry_file": (
                    "site.geojson",
                    json.dumps({"type": "MultiPolygon", "coordinates": []}),
                )
            },
        )

        assert response.status_code == 400
        assert response.json()["error"] == "unsupported_geometry_type"

    @patch("app.boundary.router._find_intersecting_edps", _mock_no_edp_intersections)
    def test_wgs84_boundary_outside_the_grid_is_reported_as_outside_any_edp(
        self, client
    ):
        in_france = [[2.0, 48.0], [2.001, 48.0], [2.001, 48.001], [2.0, 48.0]]

        response = client.post(
            "/check-boundary",
            files={
                "geometry_file": (
                    "site.geojson",
                    json.dumps({"type": "Polygon", "coordinates": [in_france]}),
                )
            },
        )

        assert response.status_code == 200
        assert response.json()["intersectingEdps"] == []

    @patch("app.boundary.router._find_intersecting_edps", _mock_no_edp_intersections)
    def test_null_crs_is_read_as_wgs84(self, client):
        """load_boundary relies on GDAL defaulting GeoJSON to WGS84."""
        geojson = {"type": "Polygon", "coordinates": [_WGS84_SQUARE], "crs": None}

        response = _post_boundary_file(
            client,
            "site.geojson",
            BytesIO(json.dumps(geojson).encode()),
            "application/geo+json",
        )

        assert response.status_code == 200
        first_vertex = response.json()["boundaryGeometryWgs84"]["coordinates"][0][0]
        assert first_vertex == pytest.approx([1.0, 52.0])

    def test_unclosed_polygon_in_a_geometry_collection_is_reported_by_type(
        self, client
    ):
        collection = {
            "type": "GeometryCollection",
            "geometries": [{"type": "Polygon", "coordinates": [_WGS84_SQUARE[:-1]]}],
        }

        response = _post_boundary_file(
            client,
            "site.geojson",
            BytesIO(json.dumps(collection).encode()),
            "application/geo+json",
        )

        assert response.status_code == 400
        assert response.json()["error"] == "unsupported_geometry_type"

    @patch("app.boundary.router._find_intersecting_edps", _mock_no_edp_intersections)
    def test_kml_upload_is_read(self, client):
        response = _post_boundary_file(
            client,
            "site.kml",
            BytesIO(_KML_SQUARE),
            "application/vnd.google-earth.kml+xml",
        )

        assert response.status_code == 200
        assert response.json()["boundaryMetadata"]["area"]["hectares"] > 0

    @patch("app.boundary.router._find_intersecting_edps", _mock_no_edp_intersections)
    def test_kml_heights_are_dropped(self, client):
        # The WGS84 geometry is sent back later to /compare-boundaries, which
        # rejects 3D GeoJSON as EPSG:4979.
        response = _post_boundary_file(
            client,
            "site.kml",
            BytesIO(_KML_SQUARE_WITH_HEIGHTS),
            "application/vnd.google-earth.kml+xml",
        )

        assert response.status_code == 200
        ring = response.json()["boundaryGeometryWgs84"]["coordinates"][0]
        assert all(len(point) == 2 for point in ring)


class TestMalformedGeoJson:
    """The raw-JSON checks that run before GDAL must survive any JSON at all."""

    @pytest.mark.parametrize(
        "content",
        [
            pytest.param(
                b'{"type": "Polygon", "coordinates": 1}', id="coordinates-not-an-array"
            ),
            pytest.param(
                b'{"type": "FeatureCollection", "features": 1}',
                id="features-not-an-array",
            ),
            pytest.param(
                b'{"type": "GeometryCollection", "geometries": 1}',
                id="geometries-not-an-array",
            ),
            pytest.param(
                b'{"type": "Polygon", "coordinates": [[[' + b"9" * 5000 + b", 1]]]}",
                id="number-too-long",
            ),
            pytest.param(
                b'{"type": "GeometryCollection", "geometries": [' * 3000 + b"]}" * 3000,
                id="nesting-too-deep-to-walk",
            ),
            pytest.param(
                b'{"type": "GeometryCollection", "geometries": [' * 20000
                + b"]}" * 20000,
                id="nesting-too-deep-to-parse",
            ),
        ],
    )
    def test_is_rejected_as_unreadable(self, client, content):
        response = _post_boundary(client, "malformed.geojson", content)

        assert response.status_code == 400
        assert response.json()["error"] == "unreadable_geometry_file"


class TestZipContents:
    def test_entry_escaping_the_extract_directory_is_rejected(self, client):
        zip_buf = _zip_of({"../../outside.geojson": _GEOJSON_SQUARE})

        response = _post_boundary_file(client, "site.zip", zip_buf, "application/zip")

        assert response.status_code == 400
        assert response.json()["error"] == "zip_unsafe_path"

    def test_zip_without_a_geometry_file_is_rejected(self, client):
        zip_buf = _zip_of({"notes.txt": "no boundary here"})

        response = _post_boundary_file(client, "site.zip", zip_buf, "application/zip")

        assert response.status_code == 400
        assert response.json()["error"] == "zip_missing_shapefile"

    def test_total_uncompressed_size_over_the_cap_is_rejected(self, client):
        # Deflate turns 50 MB of zeros into a ~50 KB upload, so the compressed
        # size cap cannot see it — only the declared uncompressed total can.
        zip_buf = BytesIO()
        with zipfile.ZipFile(zip_buf, "w", zipfile.ZIP_DEFLATED) as zf:
            zf.writestr("site.shp", b"\0" * (50 * 1024 * 1024 + 1))
        zip_buf.seek(0)

        response = _post_boundary_file(client, "site.zip", zip_buf, "application/zip")

        assert response.status_code == 400
        assert response.json()["error"] == "zip_total_too_large"

    def test_entry_count_over_the_cap_is_rejected(self, client):
        zip_buf = _zip_of({f"file{i}.txt": "x" for i in range(101)})

        response = _post_boundary_file(client, "site.zip", zip_buf, "application/zip")

        assert response.status_code == 400
        assert response.json()["error"] == "zip_too_many_files"

    @patch("app.boundary.router._find_intersecting_edps", _mock_no_edp_intersections)
    def test_entry_count_at_the_cap_is_still_accepted(self, client):
        entries = {f"file{i}.txt": "ignored" for i in range(99)}
        entries["site.geojson"] = _GEOJSON_SQUARE
        zip_buf = _zip_of(entries)

        response = _post_boundary_file(client, "site.zip", zip_buf, "application/zip")

        assert response.status_code == 200

    @pytest.mark.parametrize(
        ("entry", "content"),
        [
            pytest.param("site.geojson", _GEOJSON_SQUARE, id="geojson"),
            pytest.param("site.kml", _KML_SQUARE, id="kml"),
        ],
    )
    @patch("app.boundary.router._find_intersecting_edps", _mock_no_edp_intersections)
    def test_geometry_file_is_found_without_being_named(self, client, entry, content):
        zip_buf = _zip_of({"notes.txt": "ignored", entry: content})

        response = _post_boundary_file(client, "site.zip", zip_buf, "application/zip")

        assert response.status_code == 200

    @patch("app.boundary.router._find_intersecting_edps", _mock_no_edp_intersections)
    def test_named_geojson_entry_is_read(self, client):
        zip_buf = _zip_of({"site.geojson": _GEOJSON_SQUARE})

        response = _post_boundary_file(
            client,
            "site.zip",
            zip_buf,
            "application/zip",
            boundary_filename="site.geojson",
        )

        assert response.status_code == 200

    def test_name_found_in_two_directories_is_ambiguous(self, client):
        zip_buf = _zip_of(
            {"a/site.geojson": _GEOJSON_SQUARE, "b/site.geojson": _GEOJSON_SQUARE}
        )

        response = _post_boundary_file(
            client,
            "site.zip",
            zip_buf,
            "application/zip",
            boundary_filename="site.geojson",
        )

        assert response.status_code == 400
        assert response.json()["error"] == "zip_ambiguous_filename"


class TestRejectionLogging:
    """A rejected boundary is logged as an error, not the usual 4xx warning."""

    @staticmethod
    def _logged_levels(caplog):
        return [
            record.levelno
            for record in caplog.records
            if record.name == "app.common.tracing"
        ]

    @pytest.mark.parametrize(
        ("filename", "content", "status_code"),
        [
            ("bad.geojson", b"not valid json", 400),
            ("data.csv", b"col1,col2\n1,2", 400),
        ],
    )
    def test_logs_a_rejected_file_as_an_error(
        self, client, caplog, filename, content, status_code
    ):
        with caplog.at_level(logging.INFO):
            response = _post_boundary(client, filename, content)

        assert response.status_code == status_code
        assert self._logged_levels(caplog) == [logging.ERROR]

    def test_logs_an_oversized_file_as_an_error(self, client, caplog):
        from app.boundary.router import _max_upload_bytes

        content = b"x" * (_max_upload_bytes + 1)
        with caplog.at_level(logging.INFO):
            response = _post_boundary(client, "huge.geojson", content)

        assert response.status_code == 413
        assert self._logged_levels(caplog) == [logging.ERROR]

    def test_logs_a_missing_crs_as_an_error(self, client, caplog):
        zip_buf = _make_shapefile_zip_without_crs()
        with caplog.at_level(logging.INFO):
            response = _post_boundary_file(
                client, "no_crs.zip", zip_buf, "application/zip"
            )

        assert response.status_code == 422
        assert self._logged_levels(caplog) == [logging.ERROR]

    @staticmethod
    def _logged_message(caplog):
        [message] = [
            record.getMessage()
            for record in caplog.records
            if record.name == "app.common.tracing"
        ]
        return message

    def test_logs_the_code_and_what_was_read_but_no_coordinates(self, client, caplog):
        content = _make_geojson_bytes(coordinates=_BNG_COORDINATES)
        with caplog.at_level(logging.INFO):
            _post_boundary(client, "bng-no-crs.geojson", content)

        message = self._logged_message(caplog)
        assert message.endswith(
            "- missing_crs [format=geojson crs=EPSG:4326 crs_assumed=True "
            "geometry=Polygon features=1 vertices=5 has_z=False]"
        )
        easting = str(_BNG_COORDINATES[0][0][0])
        assert easting not in message

    def test_logs_a_rejected_crs_by_its_code_in_a_zip(self, client, caplog):
        content = _make_geojson_bytes(crs="urn:ogc:def:crs:EPSG::3857")
        zip_buf = _zip_of({"site.geojson": content})
        with caplog.at_level(logging.INFO):
            _post_boundary_file(client, "site.zip", zip_buf, "application/zip")

        assert self._logged_message(caplog).endswith(
            "- unsupported_crs [format=zip:geojson crs=EPSG:3857]"
        )

    def test_never_logs_an_unknown_suffix_from_a_zip(self, client, caplog):
        zip_buf = _zip_of(
            {"plan.private-project": _make_geojson_bytes(coordinates=_BNG_COORDINATES)}
        )
        with caplog.at_level(logging.INFO):
            _post_boundary_file(
                client,
                "site.zip",
                zip_buf,
                "application/zip",
                boundary_filename="plan.private-project",
            )

        message = self._logged_message(caplog)
        assert "format=zip:other" in message
        assert "private-project" not in message

    def test_never_logs_the_declared_crs_text(self, client, caplog):
        content = _make_geojson_bytes(crs="not a crs but some caller text")
        with caplog.at_level(logging.INFO):
            _post_boundary(client, "site.geojson", content)

        message = self._logged_message(caplog)
        assert message.endswith("- unsupported_crs [format=geojson crs=unrecognised]")
        assert "caller text" not in message

    def test_logs_an_unparseable_multipart_body_as_an_error(self, client, caplog):
        # FastAPI rejects this before it runs any route dependency.
        with caplog.at_level(logging.INFO):
            response = client.post(
                "/check-boundary",
                content=b"x",
                headers={"Content-Type": "multipart/form-data"},
            )

        assert response.status_code == 400
        assert self._logged_levels(caplog) == [logging.ERROR]

    def test_logs_a_request_without_a_file_as_an_error(self, client, caplog):
        with caplog.at_level(logging.INFO):
            response = client.post("/check-boundary")

        assert response.status_code == 422
        assert self._logged_levels(caplog) == [logging.ERROR]
