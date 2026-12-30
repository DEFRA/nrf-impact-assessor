"""find_intersecting_lpas against real PostGIS."""

import logging

import pytest
from shapely.geometry import box

from app.boundary.lpas import UnnamedLpaError, find_intersecting_lpas
from app.repositories.repository import Repository
from tests.conftest import LPA_BROADLAND, LPA_NORTH_NORFOLK

from .conftest import TEST_BOUNDARY_BOX, bng_gdf, insert_spatial_row, set_active_version

pytestmark = pytest.mark.integration

LPAS_LOGGER = "app.boundary.lpas"
TABLE = "lpa_boundaries"


def test_boundary_inside_one_lpa_returns_its_name(repository: Repository):
    insert_spatial_row(
        repository, TABLE, LPA_BROADLAND, box(599000, 299000, 602000, 302000).wkt
    )
    set_active_version(repository, TABLE, 1)

    assert find_intersecting_lpas(bng_gdf(TEST_BOUNDARY_BOX), repository) == [
        LPA_BROADLAND
    ]


def test_boundary_across_two_lpas_returns_both_sorted(repository: Repository):
    insert_spatial_row(
        repository, TABLE, LPA_NORTH_NORFOLK, box(600500, 299000, 602000, 302000).wkt
    )
    insert_spatial_row(
        repository, TABLE, LPA_BROADLAND, box(599000, 299000, 600500, 302000).wkt
    )
    set_active_version(repository, TABLE, 1)

    assert find_intersecting_lpas(bng_gdf(TEST_BOUNDARY_BOX), repository) == [
        LPA_BROADLAND,
        LPA_NORTH_NORFOLK,
    ]


def test_any_shared_area_counts_however_small(repository: Repository):
    """A 1 m by 1 m clip of the boundary's corner is still an overlap."""
    insert_spatial_row(
        repository, TABLE, LPA_BROADLAND, box(599000, 299000, 600001, 300001).wkt
    )
    set_active_version(repository, TABLE, 1)

    assert find_intersecting_lpas(bng_gdf(TEST_BOUNDARY_BOX), repository) == [
        LPA_BROADLAND
    ]


@pytest.mark.parametrize(
    ("depth_m", "expected"),
    [
        # Across the boundary's 1 km edge: 0.0005 m², a reprojection sliver.
        pytest.param(0.0000005, [], id="sliver-below-floor"),
        # 0.002 m², just over the 0.001 m² floor.
        pytest.param(0.000002, [LPA_BROADLAND], id="just-over-floor"),
    ],
)
def test_an_overlap_below_the_noise_floor_is_left_out(
    repository: Repository, depth_m, expected
):
    insert_spatial_row(
        repository,
        TABLE,
        LPA_BROADLAND,
        box(601000 - depth_m, 300000, 602000, 301000).wkt,
    )
    set_active_version(repository, TABLE, 1)

    assert find_intersecting_lpas(bng_gdf(TEST_BOUNDARY_BOX), repository) == expected


def test_an_lpa_sharing_only_an_edge_is_left_out(
    repository: Repository, caplog: pytest.LogCaptureFixture
):
    insert_spatial_row(
        repository, TABLE, LPA_BROADLAND, box(601000, 300000, 602000, 301000).wkt
    )
    set_active_version(repository, TABLE, 1)

    with caplog.at_level(logging.ERROR, logger=LPAS_LOGGER):
        result = find_intersecting_lpas(bng_gdf(TEST_BOUNDARY_BOX), repository)

    assert result == []
    assert "found no LPA" in caplog.text


def test_only_the_active_version_is_read(repository: Repository):
    insert_spatial_row(
        repository, TABLE, "Old Authority", TEST_BOUNDARY_BOX.wkt, version=1
    )
    insert_spatial_row(
        repository, TABLE, LPA_BROADLAND, TEST_BOUNDARY_BOX.wkt, version=2
    )
    set_active_version(repository, TABLE, 2)

    assert find_intersecting_lpas(bng_gdf(TEST_BOUNDARY_BOX), repository) == [
        LPA_BROADLAND
    ]


def test_an_lpa_stored_as_several_polygons_is_named_once(repository: Repository):
    insert_spatial_row(
        repository, TABLE, LPA_BROADLAND, box(600000, 300000, 600400, 301000).wkt
    )
    insert_spatial_row(
        repository, TABLE, f" {LPA_BROADLAND} ", box(600500, 300000, 601000, 301000).wkt
    )
    set_active_version(repository, TABLE, 1)

    assert find_intersecting_lpas(bng_gdf(TEST_BOUNDARY_BOX), repository) == [
        LPA_BROADLAND
    ]


@pytest.mark.parametrize(
    "blank_name",
    [pytest.param(None, id="null"), pytest.param("   ", id="whitespace")],
)
def test_an_overlapping_lpa_with_no_name_fails_the_lookup(
    repository: Repository, caplog: pytest.LogCaptureFixture, blank_name
):
    """A named LPA beside it is not returned on its own: a list missing an LPA
    would look complete wherever it is shown."""
    insert_spatial_row(
        repository, TABLE, LPA_BROADLAND, box(599000, 299000, 600500, 302000).wkt
    )
    unnamed_id = insert_spatial_row(
        repository, TABLE, blank_name, box(600500, 299000, 602000, 302000).wkt
    )
    set_active_version(repository, TABLE, 1)
    gdf = bng_gdf(TEST_BOUNDARY_BOX)

    with (
        caplog.at_level(logging.ERROR, logger=LPAS_LOGGER),
        pytest.raises(UnnamedLpaError),
    ):
        find_intersecting_lpas(gdf, repository)

    assert unnamed_id in caplog.text


def test_an_unnamed_lpa_the_boundary_does_not_overlap_is_ignored(
    repository: Repository,
):
    insert_spatial_row(repository, TABLE, LPA_BROADLAND, TEST_BOUNDARY_BOX.wkt)
    insert_spatial_row(repository, TABLE, None, box(700000, 300000, 701000, 301000).wkt)
    set_active_version(repository, TABLE, 1)

    assert find_intersecting_lpas(bng_gdf(TEST_BOUNDARY_BOX), repository) == [
        LPA_BROADLAND
    ]


def test_a_boundary_not_in_british_national_grid_is_refused(repository: Repository):
    """A WGS84 boundary would otherwise match no LPA and pass for a data gap."""
    wgs84_boundary = bng_gdf(TEST_BOUNDARY_BOX).to_crs("EPSG:4326")

    with pytest.raises(ValueError, match="EPSG:27700"):
        find_intersecting_lpas(wgs84_boundary, repository)
