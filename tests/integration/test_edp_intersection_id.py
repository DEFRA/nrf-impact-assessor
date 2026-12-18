"""_find_intersecting_edps against real PostGIS: each EDP the boundary lies in
is reported with the EDP_Id its polygon carries, from the active version."""

import pytest
from shapely.geometry import box

from app.boundary.router import _find_intersecting_edps
from app.repositories.repository import Repository

from .conftest import (
    TEST_BOUNDARY_BOX,
    bng_gdf,
    insert_edp_boundary,
    set_active_version,
)

pytestmark = pytest.mark.integration

_BOUNDARY = bng_gdf(box(600400, 300400, 600600, 300600))


def test_reports_the_edp_id_of_the_intersected_polygon(repository: Repository):
    insert_edp_boundary(repository, "Norfolk EDP", TEST_BOUNDARY_BOX.wkt, edp_id=7)

    [edp] = _find_intersecting_edps(_BOUNDARY, repository)

    assert (edp["label"], edp["edpId"]) == ("Norfolk EDP", 7)


def test_reports_the_edp_id_from_the_active_version(repository: Repository):
    insert_edp_boundary(
        repository, "Norfolk EDP", TEST_BOUNDARY_BOX.wkt, edp_id=7, version=1
    )
    insert_edp_boundary(
        repository, "Norfolk EDP", TEST_BOUNDARY_BOX.wkt, edp_id=8, version=2
    )
    set_active_version(repository, "edp_boundary_layer", 2)

    [edp] = _find_intersecting_edps(_BOUNDARY, repository)

    assert edp["edpId"] == 8
