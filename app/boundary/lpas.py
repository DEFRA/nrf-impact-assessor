"""Local planning authority (LPA) lookup for a boundary.

The backend saves the names against the quote, and they are shown to Natural
England, so the list is either complete or not given at all.
"""

import logging

import geopandas as gpd
from geoalchemy2.functions import (
    ST_Area,
    ST_CollectionExtract,
    ST_GeomFromText,
    ST_Intersection,
    ST_Intersects,
    ST_Relate,
    ST_SetSRID,
)
from sqlalchemy import select

from app.config import CONSTANTS
from app.data_sync.active_version import get_active_version
from app.models.db import LpaBoundaries
from app.repositories.repository import Repository

logger = logging.getLogger(__name__)

# Smallest overlap with an LPA that puts it on the list.
#
# A boundary drawn or traced along a council border rarely meets it exactly:
# reprojecting a WGS84 boundary can leave a sliver measured in square
# millimetres on the far side. Without a floor that sliver would name the
# neighbouring LPA in the quote and in the email to Natural England.
#
# The same noise floor as the exclusion-zone check: 0.001 m² (10 cm²) is
# cleared by any real overlap, so it absorbs arithmetic only and must not grow
# into a drawing allowance.
_MIN_LPA_OVERLAP_SQM = 0.001


class UnnamedLpaError(Exception):
    """An LPA the boundary overlaps has a NULL or blank name.

    Raised rather than leaving the LPA out: a shorter list would look complete
    to whoever reads it, and once saved it would never be looked up again.
    """


def find_intersecting_lpas(gdf: gpd.GeoDataFrame, repository: Repository) -> list[str]:
    """Return the names of the LPAs the boundary overlaps, distinct and sorted.

    The boundary must be in EPSG:27700, the CRS of `lpa_boundaries`. Any real
    shared area counts; an LPA that only shares an edge with the boundary, or
    overlaps it by less than `_MIN_LPA_OVERLAP_SQM`, does not. One LPA may be
    stored as several polygons, so names are deduplicated after trimming.

    Returns an empty list, and logs an error, when no LPA overlaps the
    boundary: the LPAs cover the whole EDP area, so that points at the data.

    Raises:
        ValueError: If the boundary is not in EPSG:27700, which would otherwise
            silently match no LPA.
        UnnamedLpaError: If an overlapping LPA has a NULL or blank name.
    """
    if gdf.crs is None or gdf.crs.to_epsg() != 27700:
        message = f"Boundary must be in EPSG:27700, not {gdf.crs}"
        raise ValueError(message)

    boundary = gdf.union_all()
    input_geom = ST_SetSRID(ST_GeomFromText(boundary.wkt), 27700)
    overlap_area = ST_Area(
        ST_CollectionExtract(ST_Intersection(LpaBoundaries.geometry, input_geom), 3)
    )

    with repository.session() as session:
        version = get_active_version(session, "lpa_boundaries")
        stmt = select(LpaBoundaries.id, LpaBoundaries.name).where(
            LpaBoundaries.version == version,
            ST_Intersects(LpaBoundaries.geometry, input_geom),
            # Cheapest first, as in the exclusion-zone check: only what shares
            # area pays for the intersection the floor needs.
            ST_Relate(LpaBoundaries.geometry, input_geom, "2********"),
            overlap_area > _MIN_LPA_OVERLAP_SQM,
        )
        rows = session.execute(stmt).fetchall()

    unnamed_ids = sorted(str(row.id) for row in rows if not (row.name or "").strip())
    if unnamed_ids:
        logger.error(
            "LPA lookup failed: %d overlapping LPA row(s) have no name "
            "(table=lpa_boundaries version=%s ids=%s)",
            len(unnamed_ids),
            version,
            ",".join(unnamed_ids),
        )
        raise UnnamedLpaError(unnamed_ids)

    if not rows:
        # The bounds and area, never the geometry, so the gap in the data can
        # be found from the log alone.
        logger.error(
            "LPA lookup found no LPA for the boundary (table=lpa_boundaries "
            "version=%s srid=27700 bounds=%s area_ha=%.4f)",
            version,
            ",".join(f"{coordinate:.0f}" for coordinate in boundary.bounds),
            boundary.area / CONSTANTS.SQUARE_METRES_PER_HECTARE,
        )
        return []

    return sorted({row.name.strip() for row in rows})
