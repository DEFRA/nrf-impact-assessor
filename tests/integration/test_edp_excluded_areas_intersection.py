"""_find_intersecting_excluded_areas against real PostGIS.

Every zone is inserted by the test itself (`insert_spatial_row`), so nothing here
reads tests/data/fixtures/edp_excluded_areas.gpkg — the squares are arbitrary
EPSG:27700 coordinates (600000-601000 etc.) chosen only to be self-consistent.
"""

import pytest
from shapely.geometry import box

from app.boundary.router import (
    _find_intersecting_edps,
    _find_intersecting_excluded_areas,
)
from app.repositories.repository import Repository

from .conftest import (
    TEST_BOUNDARY_BOX,
    bng_gdf,
    insert_edp_boundary,
    insert_spatial_row,
    set_active_version,
)

pytestmark = pytest.mark.integration

EXCLUDED_AREAS = "edp_excluded_areas"


def test_overlapping_boundary_returns_site_name(repository: Repository):
    insert_spatial_row(
        repository,
        EXCLUDED_AREAS,
        "Yare Broads and Marshes SSSI",
        TEST_BOUNDARY_BOX.wkt,
    )

    # Overlaps the zone's upper-right quadrant.
    result = _find_intersecting_excluded_areas(
        bng_gdf(box(600500, 300500, 601500, 301500)), repository
    )

    assert result == ["Yare Broads and Marshes SSSI"]


def test_boundary_sharing_only_an_edge_is_not_excluded(repository: Repository):
    """Exact touch must not exclude: the zones are already buffered."""
    insert_spatial_row(
        repository,
        EXCLUDED_AREAS,
        "Yare Broads and Marshes SSSI",
        TEST_BOUNDARY_BOX.wkt,
    )

    # Shares exactly the x=601000 edge, so the intersection has zero area.
    result = _find_intersecting_excluded_areas(
        bng_gdf(box(601000, 300000, 602000, 301000)), repository
    )

    assert result == []


def test_vertex_poking_a_few_centimetres_inside_is_excluded(
    repository: Repository,
):
    """A centimetre-deep drawing slip still excludes.

    Reproduces a reported boundary that reached 10.8 cm into the River Wensum
    SSSI over 0.0067 m² — invisible at the zoom it was drawn at, and 0.001% of
    the site. The floor is a noise floor, set well below this, so the slip is
    treated as entering the zone. Raising the floor above ~0.007 m² is what
    would change this, and that is a policy call.
    """
    from shapely.geometry import Polygon

    insert_spatial_row(
        repository,
        EXCLUDED_AREAS,
        "Yare Broads and Marshes SSSI",
        TEST_BOUNDARY_BOX.wkt,
    )

    # Sits on top of the zone's y=301000 edge, dipping 10.8 cm below it across
    # 12.6 cm of that edge — the reported geometry, ~0.0068 m².
    poking = Polygon(
        [
            (600400, 301000),
            (600500, 301000),
            (600500.063, 300999.892),
            (600500.126, 301000),
            (600600, 301000),
            (600600, 301500),
            (600400, 301500),
        ]
    )

    result = _find_intersecting_excluded_areas(bng_gdf(poking), repository)

    assert result == ["Yare Broads and Marshes SSSI"]


def test_overlap_below_the_tolerance_is_not_excluded(repository: Repository):
    """Just under the floor stays eligible."""
    insert_spatial_row(
        repository,
        EXCLUDED_AREAS,
        "Yare Broads and Marshes SSSI",
        TEST_BOUNDARY_BOX.wkt,
    )

    # 1 m x 0.9 mm = 0.0009 m^2 inside the zone's northern edge.
    result = _find_intersecting_excluded_areas(
        bng_gdf(box(600400, 300999.9991, 600401, 301500)), repository
    )

    assert result == []


def test_overlap_above_the_tolerance_is_excluded(repository: Repository):
    """Just over the floor excludes.

    Paired with the test above it, this pins the threshold from both sides:
    a shift of 0.2 mm in the same edge is the whole difference.
    """
    insert_spatial_row(
        repository,
        EXCLUDED_AREAS,
        "Yare Broads and Marshes SSSI",
        TEST_BOUNDARY_BOX.wkt,
    )

    # 1 m x 1.1 mm = 0.0011 m^2 inside the zone's northern edge.
    result = _find_intersecting_excluded_areas(
        bng_gdf(box(600400, 300999.9989, 600401, 301500)), repository
    )

    assert result == ["Yare Broads and Marshes SSSI"]


def test_a_deep_intrusion_over_a_short_edge_is_excluded(repository: Repository):
    """The floor is on area, not depth: a narrow but deep cut still excludes."""
    insert_spatial_row(
        repository,
        EXCLUDED_AREAS,
        "Yare Broads and Marshes SSSI",
        TEST_BOUNDARY_BOX.wkt,
    )

    # 5 cm wide but 10 m deep — unmistakably inside the site.
    result = _find_intersecting_excluded_areas(
        bng_gdf(box(600400, 300990, 600400.05, 301500)), repository
    )

    assert result == ["Yare Broads and Marshes SSSI"]


def test_boundary_running_along_the_edge_is_not_excluded(repository: Repository):
    """Extended zero-width contact along the edge must not exclude."""
    insert_spatial_row(
        repository,
        EXCLUDED_AREAS,
        "Yare Broads and Marshes SSSI",
        TEST_BOUNDARY_BOX.wkt,
    )

    # Runs along 600 m of the zone's top edge without ever entering it.
    result = _find_intersecting_excluded_areas(
        bng_gdf(box(600200, 301000, 600800, 301500)), repository
    )

    assert result == []


def test_disjoint_boundary_returns_empty(repository: Repository):
    insert_spatial_row(
        repository,
        EXCLUDED_AREAS,
        "Yare Broads and Marshes SSSI",
        TEST_BOUNDARY_BOX.wkt,
    )

    result = _find_intersecting_excluded_areas(
        bng_gdf(box(650000, 350000, 651000, 351000)), repository
    )

    assert result == []


def test_non_active_version_rows_are_ignored(repository: Repository):
    zone = TEST_BOUNDARY_BOX.wkt
    insert_spatial_row(repository, EXCLUDED_AREAS, "Stale SSSI", zone, version=1)
    insert_spatial_row(repository, EXCLUDED_AREAS, "Current SSSI", zone, version=2)
    set_active_version(repository, "edp_excluded_areas", 2)

    result = _find_intersecting_excluded_areas(
        bng_gdf(box(600500, 300500, 601500, 301500)), repository
    )

    assert result == ["Current SSSI"]


def test_names_are_deduplicated_and_sorted(repository: Repository):
    """Dedup, sort and NULL handling are contractual.

    The committed fixture cannot demonstrate them: its three site names are
    unique, already in alphabetical order, and non-null.
    """
    zone_a = TEST_BOUNDARY_BOX.wkt
    zone_b = box(600000, 301000, 601000, 302000).wkt
    zone_c = box(600000, 302000, 601000, 303000).wkt
    # Same site, two polygons -> one name.
    insert_spatial_row(repository, EXCLUDED_AREAS, "Zulu SSSI", zone_a)
    insert_spatial_row(repository, EXCLUDED_AREAS, "Zulu SSSI", zone_b)
    # Inserted after Zulu, so ordering cannot come from insertion order.
    insert_spatial_row(repository, EXCLUDED_AREAS, "Alpha SSSI", zone_c)
    # Unnamed row: reported under a placeholder, never dropped — see
    # test_blank_named_zone_still_reports_the_overlap for why.
    insert_spatial_row(repository, EXCLUDED_AREAS, None, zone_c)

    result = _find_intersecting_excluded_areas(
        bng_gdf(box(600500, 300500, 600600, 302500)), repository
    )

    assert result == ["Alpha SSSI", "Unnamed exclusion area", "Zulu SSSI"]


def test_names_are_stripped_of_surrounding_whitespace(repository: Repository):
    """A padded name and its clean twin are one site, listed once and unpadded."""
    zone_a = TEST_BOUNDARY_BOX.wkt
    zone_b = box(600000, 301000, 601000, 302000).wkt
    insert_spatial_row(repository, EXCLUDED_AREAS, "  Broads SSSI ", zone_a)
    insert_spatial_row(repository, EXCLUDED_AREAS, "Broads SSSI", zone_b)

    result = _find_intersecting_excluded_areas(
        bng_gdf(box(600500, 300500, 600600, 301500)), repository
    )

    assert result == ["Broads SSSI"]


def test_edp_query_ignores_non_active_version_rows(repository: Repository):
    """Version filtering needs its own test for the EDP query.

    An exclusion hit skips the EDP query entirely, so no exclusion row is
    inserted here — otherwise this code path would never execute.
    """
    edp = TEST_BOUNDARY_BOX.wkt
    insert_edp_boundary(repository, "Stale EDP", edp, version=1)
    insert_edp_boundary(repository, "Current EDP", edp, version=2)
    set_active_version(repository, "edp_boundary_layer", 2)

    results = _find_intersecting_edps(
        bng_gdf(box(600500, 300500, 601500, 301500)), repository
    )

    assert [r["label"] for r in results] == ["Current EDP"]


def test_edp_sharing_only_an_edge_is_not_listed(repository: Repository):
    """Only the EDPs the boundary lies in are listed.

    The boundary sits inside West EDP and runs along its border with East EDP,
    so East EDP shares an edge with it but none of its area.
    """
    insert_edp_boundary(repository, "West EDP", TEST_BOUNDARY_BOX.wkt)
    insert_edp_boundary(repository, "East EDP", box(601000, 300000, 602000, 301000).wkt)

    results = _find_intersecting_edps(
        bng_gdf(box(600800, 300400, 601000, 300600)), repository
    )

    assert [r["label"] for r in results] == ["West EDP"]


# ---------------------------------------------------------------------------
# Overlap detection must not depend on name quality (fail-closed)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("blank_name", ["", "   ", "\t", None])
def test_blank_named_zone_still_reports_the_overlap(repository, blank_name):
    """A nameless zone must never read as "no overlap".

    Dropping the row from the name list would empty the list, and the endpoint
    gates on that list being non-empty — so the boundary would wrongly continue
    down the EDP route instead of going to HRA.
    """
    insert_spatial_row(repository, EXCLUDED_AREAS, blank_name, TEST_BOUNDARY_BOX.wkt)

    result = _find_intersecting_excluded_areas(
        bng_gdf(box(600500, 300500, 601500, 301500)), repository
    )

    assert result != []
    assert result == ["Unnamed exclusion area"]


def test_blank_column_name_with_populated_site_name_still_reports_overlap(
    repository: Repository,
):
    """The QC rule guards attributes.site_name; the query reads `name`.

    A row satisfying QC can still have a blank `name`, so detection must not
    rest on that column being populated.
    """
    insert_spatial_row(
        repository,
        EXCLUDED_AREAS,
        "   ",
        TEST_BOUNDARY_BOX.wkt,
        attributes={"site_name": "Blank Name SSSI"},
    )

    result = _find_intersecting_excluded_areas(
        bng_gdf(box(600500, 300500, 601500, 301500)), repository
    )

    assert result == ["Unnamed exclusion area"]


def test_named_and_unnamed_zones_are_both_reported(repository: Repository):
    """A real name alongside a blank one keeps both signals."""
    insert_spatial_row(
        repository,
        EXCLUDED_AREAS,
        "Yare Broads and Marshes SSSI",
        TEST_BOUNDARY_BOX.wkt,
    )
    insert_spatial_row(
        repository, EXCLUDED_AREAS, "  ", box(600000, 301000, 601000, 302000).wkt
    )

    result = _find_intersecting_excluded_areas(
        bng_gdf(box(600500, 300500, 600600, 301500)), repository
    )

    assert result == ["Unnamed exclusion area", "Yare Broads and Marshes SSSI"]
