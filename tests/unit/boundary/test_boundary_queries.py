"""Unit tests for the /check-boundary query helpers and loader edge cases.

The endpoint tests patch these functions out, and the integration tests need
PostGIS, so the control flow and row mapping are exercised here against a
stubbed repository session.
"""

from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import geopandas as gpd
import pytest
from shapely.geometry import Polygon

from app.boundary.loading import _epsg_code_name, _geojson_declares_crs
from app.boundary.router import _find_intersecting_excluded_areas, _is_within_edp

UNNAMED = "Unnamed exclusion area"


@pytest.fixture
def boundary_gdf():
    return gpd.GeoDataFrame(
        geometry=[Polygon([(0, 0), (0, 100), (100, 100), (100, 0)])],
        crs="EPSG:27700",
    )


@pytest.fixture(autouse=True)
def _active_version():
    with patch("app.boundary.router.get_active_version", return_value=1):
        yield


def _repository(session):
    repository = MagicMock()
    repository.session.return_value.__enter__.return_value = session
    return repository


def _repository_returning_rows(rows):
    session = MagicMock()
    session.execute.return_value.fetchall.return_value = rows
    return _repository(session)


def _repository_scalars(*scalars):
    """A repository whose successive queries each return the given scalar."""
    session = MagicMock()
    session.execute.side_effect = [
        MagicMock(**{"scalar.return_value": scalar}) for scalar in scalars
    ]
    return _repository(session), session


class TestFindIntersectingExcludedAreasMapping:
    def test_no_rows_means_no_excluded_areas(self, boundary_gdf):
        repository = _repository_returning_rows([])

        assert _find_intersecting_excluded_areas(boundary_gdf, repository) == []

    @pytest.mark.parametrize("name", [None, "", "   "])
    def test_a_blank_name_still_reports_the_overlap(self, boundary_gdf, name):
        """Dropping a nameless zone would read as "no overlap" and fail open."""
        repository = _repository_returning_rows([SimpleNamespace(name=name)])

        result = _find_intersecting_excluded_areas(boundary_gdf, repository)

        assert result == [UNNAMED]

    def test_names_are_stripped_deduplicated_and_sorted(self, boundary_gdf):
        rows = [
            SimpleNamespace(name="Wensum SSSI"),
            SimpleNamespace(name="  Broads SSSI "),
            SimpleNamespace(name="Wensum SSSI"),
            SimpleNamespace(name="Broads SSSI"),
        ]
        repository = _repository_returning_rows(rows)

        result = _find_intersecting_excluded_areas(boundary_gdf, repository)

        assert result == ["Broads SSSI", "Wensum SSSI"]

    def test_named_and_unnamed_zones_are_both_reported(self, boundary_gdf):
        rows = [SimpleNamespace(name="Wensum SSSI"), SimpleNamespace(name=None)]
        repository = _repository_returning_rows(rows)

        result = _find_intersecting_excluded_areas(boundary_gdf, repository)

        assert result == [UNNAMED, "Wensum SSSI"]


class TestIsWithinEdpControlFlow:
    def test_one_edp_covering_the_boundary_skips_the_tolerance_query(
        self, boundary_gdf
    ):
        repository, session = _repository_scalars(True)

        assert _is_within_edp(boundary_gdf, repository) is True
        assert session.execute.call_count == 1

    def test_boundary_inside_the_buffered_edp_area_is_within(self, boundary_gdf):
        repository, session = _repository_scalars(False, True)

        assert _is_within_edp(boundary_gdf, repository) is True
        assert session.execute.call_count == 2

    def test_boundary_outside_the_buffered_edp_area_is_not_within(self, boundary_gdf):
        repository, _ = _repository_scalars(False, False)

        assert _is_within_edp(boundary_gdf, repository) is False

    def test_no_edp_nearby_is_not_within(self, boundary_gdf):
        """With no EDP in reach the union is NULL, and so is the comparison."""
        repository, _ = _repository_scalars(False, None)

        assert _is_within_edp(boundary_gdf, repository) is False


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


class TestGeojsonDeclaresCrs:
    @pytest.mark.parametrize(
        "content",
        [b"not json", b"\xff", b"[" * 100_000],
        ids=["not-json", "not-utf8", "too-deeply-nested"],
    )
    def test_unreadable_content_counts_as_undeclared(self, content):
        assert _geojson_declares_crs(content) is False
