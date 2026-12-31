"""Boundary checking and comparison endpoints.

`/check-boundary` accepts a geometry file (.geojson, .kml, or .zip containing
shapefile components) and checks whether the uploaded geometry intersects with
EDP areas. `/compare-boundaries` accepts two GeoJSON boundaries and reports
whether they cover substantially the same land. `/boundary-lpas` accepts one
GeoJSON boundary and returns the local planning authorities it overlaps.
"""

import asyncio
import json
import logging
from typing import Annotated, Any

import geopandas as gpd
from fastapi import (
    APIRouter,
    Form,
    Request,
    UploadFile,
    status,
)
from fastapi.responses import JSONResponse
from geoalchemy2.functions import (
    ST_Area,
    ST_Buffer,
    ST_CollectionExtract,
    ST_CoveredBy,
    ST_DWithin,
    ST_Envelope,
    ST_Expand,
    ST_GeomFromText,
    ST_Intersection,
    ST_Intersects,
    ST_Relate,
    ST_SetSRID,
    ST_Union,
)
from pydantic import BaseModel, ConfigDict, Field, ValidationError
from pydantic.alias_generators import to_camel
from pydantic_core import ErrorDetails
from shapely.geometry.base import BaseGeometry
from sqlalchemy import exists, select

from app.boundary.catchments import (
    find_intersecting_catchments as _find_intersecting_catchments,
)
from app.boundary.loading import (
    WGS84,
    BoundaryRejectedError,
    load_boundary,
    load_boundary_with_facts,
)
from app.boundary.lpas import UnnamedLpaError, find_intersecting_lpas
from app.boundary.validation import validate_coordinate_range
from app.common.errors import ClientErrorLogLevel, LogFacts, LoggedHTTPException
from app.config import ApiServerConfig
from app.repositories.engine import get_shared_repository
from nrf_impact_core.active_version import get_active_version
from nrf_impact_core.config import CONSTANTS
from nrf_impact_core.models import EdpBoundaryLayer, EdpExcludedAreas
from nrf_impact_core.repository import Repository

logger = logging.getLogger(__name__)

_VALID_GEOM_TYPES = {"Polygon"}
# Stands in for an exclusion zone whose name is missing or blank. The boundary
# is still ineligible, so the overlap must be reported even when we cannot say
# which site caused it.
_UNNAMED_EXCLUDED_AREA = "Unnamed exclusion area"

# Furthest any point of the boundary may lie outside the EDP area before it
# counts as a breach of the EDP's outer edge.
#
# A distance, not an area like CONSTANTS.MIN_OVERLAP_SQM: a boundary traced
# along the EDP edge overshoots it by coordinate noise along the whole traced
# length, so any area floor is eventually exceeded by a long enough edge. It
# bounds how far the boundary reaches out, never how wide the part outside is,
# so a narrow spur running far outside is still a breach.
#
# 10 cm covers the rounding of a WGS84 file at 6 decimal places (up to ~6 cm
# in Norfolk) and is still far inside the ±25 m uncertainty of the EDP
# outlines themselves, which are polygonised from a 50 m raster. Natural
# England's rule is that any breach puts the boundary out, so this is a noise
# floor only and must not grow into a drawing allowance. It deliberately
# forgives a slip that CONSTANTS.MIN_OVERLAP_SQM would not: an exclusion
# protects a sensitive site, the EDP edge only bounds the scheme.
_EDP_EDGE_TOLERANCE_M = 0.1

# Smallest share of the two boundaries' combined area that must be common to
# both for them to count as the same land: intersection over union, so the
# answer does not depend on which boundary is passed first.
_MIN_BOUNDARY_MATCH_RATIO = 0.95

_BOUNDARY_ORIGINAL = "boundaryOriginal"
_BOUNDARY_NEW = "boundaryNew"
_BOUNDARY = "boundary"

# Read after the name of the boundary at fault, e.g. "boundaryNew must not
# contain holes". Codes shared with /check-boundary mean the same thing there.
_BOUNDARY_ERROR_MESSAGES = {
    "coordinates_out_of_range": "has coordinates outside Great Britain",
    "duplicate_vertices": "repeats the same point consecutively",
    "geometry_has_holes": "must not contain holes",
    "invalid_geometry": "has a missing or invalid geometry",
    "missing_crs": "has coordinates that are not WGS84 but declares no CRS",
    "multiple_features": "must contain exactly one polygon",
    "no_polygon_found": "does not contain a polygon",
    "self_intersecting_geometry": "has edges that cross each other",
    "unclosed_ring": "must end on the same point it starts on",
    "unreadable_geometry_file": "is not readable as GeoJSON",
    "unsupported_crs": "must use EPSG:4326 or EPSG:27700",
    "unsupported_geometry_type": "must be a single polygon",
}


router = APIRouter()

_config = ApiServerConfig()
_max_upload_bytes = _config.max_upload_bytes
# Each boundary in a comparison may be as large as an uploaded file.
_max_compare_body_bytes = 2 * _max_upload_bytes
# The boundary arrives as GeoJSON written out from the stored quote, which can
# be larger than the KML or zipped shapefile /check-boundary accepted it from.
# Refusing it would fail the lookup on every retry for that quote.
_max_boundary_lpas_body_bytes = 2 * _max_upload_bytes


def _get_repository() -> Repository:
    """Return the process-wide shared Repository."""
    return get_shared_repository()


class _WireModel(BaseModel):
    """Base for every model on the /check-boundary wire contract.

    Fields stay snake_case in Python and serialise as camelCase via the alias
    generator, so no field needs to spell its own alias. `populate_by_name`
    keeps construction by field name working for the handlers that build these
    models directly.
    """

    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True)


class GeoJsonCrs(_WireModel):
    """The named-CRS member carried on the original-CRS geometry."""

    type: str
    properties: dict[str, str]


class BoundaryGeometryOriginal(_WireModel):
    """The uploaded polygon in its own CRS, which the `crs` member names."""

    type: str
    coordinates: list[list[list[float]]]
    crs: GeoJsonCrs


class BoundaryGeometryWgs84(_WireModel):
    """The uploaded polygon reprojected to WGS84.

    No `crs` member: RFC 7946 mandates WGS84, so naming it would be noise. The
    field is absent from the model, not optional, to keep it off the wire.
    """

    type: str
    coordinates: list[list[list[float]]]


class GeoJsonFeatureCollection(_WireModel):
    """A rejected geometry, previewed as `GeoDataFrame.to_json()` emits it.

    The 400 invalid-geometry path puts a whole FeatureCollection in the
    `boundaryGeometryWgs84` field where the 200 path puts a bare Polygon. That
    asymmetry predates these models and the frontend preview depends on it, so
    it is modelled as-is rather than normalised away.

    Features stay plain dicts on purpose: what gets rejected may be a
    LineString, an empty polygon, or a geometry that is missing entirely, so
    constraining them here would turn a preview into a 500.
    """

    model_config = ConfigDict(extra="allow")

    type: str
    features: list[dict]


class BoundaryArea(_WireModel):
    hectares: float
    acres: float


class BoundaryPerimeter(_WireModel):
    kilometres: float
    miles: float


class BoundaryBounds(_WireModel):
    """Corners of the WGS84 bounding box, each an [lon, lat] pair."""

    top_left: list[float]
    top_right: list[float]
    bottom_right: list[float]
    bottom_left: list[float]


class BoundaryMetadata(_WireModel):
    """Derived measurements the frontend uses to label and frame the boundary."""

    area: BoundaryArea
    perimeter: BoundaryPerimeter
    centre: list[float]
    bounds: BoundaryBounds


class IntersectingCatchment(_WireModel):
    """One nutrient-neutrality catchment the boundary falls in.

    `catchment_id` is the NN polygon OID for the data version the boundary was
    checked against — a join key for that check, not a durable reference. It is
    None when the polygon carries no OID.
    """

    label: str
    catchment_overlap_percentage: float
    catchment_id: str | None = None


class IntersectingEdp(_WireModel):
    """One EDP area the boundary overlaps.

    `catchments` is a property of the boundary rather than of this EDP; it is
    repeated on each entry so a consumer reading a single EDP has it to hand.
    """

    label: str | None
    edp_id: int
    overlap_area_ha: float
    overlap_area_sqm: float
    overlap_percentage: float
    catchments: list[IntersectingCatchment] = Field(default_factory=list)


class CheckBoundaryResponse(_WireModel):
    """The /check-boundary body, returned on success and on every error.

    A boundary is eligible for an EDP only when `intersectingExcludedAreas` is
    empty and `intersectingEdps` is not. See the endpoint docstring.
    """

    boundary_geometry_original: BoundaryGeometryOriginal | None = None
    boundary_geometry_wgs84: BoundaryGeometryWgs84 | GeoJsonFeatureCollection | None = (
        None
    )
    intersecting_edps: list[IntersectingEdp] = Field(default_factory=list)
    intersecting_excluded_areas: list[str] = Field(default_factory=list)
    boundary_metadata: BoundaryMetadata | None = None
    error: str | None = None


def _compute_boundary_metadata(
    geom_projected,  # Shapely geometry in a metric CRS (e.g. BNG/EPSG:27700)
    geom_wgs84,  # Shapely geometry in WGS84
) -> dict:
    area_sqm = geom_projected.area
    perimeter_m = geom_projected.length
    minx, miny, maxx, maxy = geom_wgs84.bounds
    # Use the bounding-box midpoint rather than the polygon centroid: for
    # self-intersecting/invalid geometries the centroid can fall outside the
    # shape, which centres the map on the wrong area. The bbox midpoint is
    # always consistent with the bounds the map zooms to.
    return {
        "area": {
            "hectares": round(area_sqm / CONSTANTS.SQUARE_METRES_PER_HECTARE, 4),
            "acres": round(area_sqm / 4_046.856, 4),
        },
        "perimeter": {
            "kilometres": round(perimeter_m / 1_000, 4),
            "miles": round(perimeter_m / 1_609.344, 4),
        },
        "centre": [round((minx + maxx) / 2, 6), round((miny + maxy) / 2, 6)],
        "bounds": {
            "topLeft": [round(minx, 6), round(maxy, 6)],
            "topRight": [round(maxx, 6), round(maxy, 6)],
            "bottomRight": [round(maxx, 6), round(miny, 6)],
            "bottomLeft": [round(minx, 6), round(miny, 6)],
        },
    }


def _make_response(
    status_code: int = 200,
    *,
    boundary_geometry_original: dict | None = None,
    boundary_geometry_wgs84: dict | None = None,
    intersecting_edps: list | None = None,
    intersecting_excluded_areas: list | None = None,
    boundary_metadata: dict | None = None,
    error: str | None = None,
) -> JSONResponse:
    """Build a consistent JSON response for the check-boundary endpoint.

    Validating through CheckBoundaryResponse here, rather than letting FastAPI
    do it, is deliberate: the handler returns JSONResponse so it can set the
    status code on error paths, and FastAPI skips response_model validation for
    an explicit Response. Building the model by hand keeps the declared schema
    enforced on every response instead of only documented.
    """
    payload = CheckBoundaryResponse.model_validate(
        {
            "boundaryGeometryOriginal": boundary_geometry_original,
            "boundaryGeometryWgs84": boundary_geometry_wgs84,
            "intersectingEdps": intersecting_edps or [],
            "intersectingExcludedAreas": intersecting_excluded_areas or [],
            "boundaryMetadata": boundary_metadata,
            "error": error,
        }
    )
    return JSONResponse(
        status_code=status_code,
        content=payload.model_dump(by_alias=True),
    )


def _find_intersecting_excluded_areas(
    gdf: gpd.GeoDataFrame, repository: Repository
) -> list[str]:
    """Return names of EDP exclusion zones the uploaded geometry overlaps.

    A boundary overlapping any exclusion zone is not eligible for the EDP and
    must be routed to HRA instead, so the caller treats a non-empty result as
    ineligibility.

    The overlap must exceed `CONSTANTS.MIN_OVERLAP_SQM` to count. The exclusion
    zones are already buffered SSSI polygons, so a boundary that touches a zone
    edge lies outside the zone; the floor only absorbs the square-millimetre
    sliver an exact touch can leave behind. Any real entry, down to the
    centimetre-deep slips seen when drawing by hand, exceeds it and excludes.

    Names are deduplicated (one SSSI may be several polygons) and sorted so the
    response is deterministic.

    A row whose name is NULL or blank becomes `_UNNAMED_EXCLUDED_AREA` rather
    than being dropped. Dropping it would be a fail-*open* bug: the caller gates
    on this list being non-empty, so a nameless zone would read as "no overlap"
    and the boundary would wrongly continue down the EDP route. Detection has to
    depend only on geometry, never on attribute quality — the QC rules reduce
    how often the placeholder is needed, they do not make it unnecessary.
    """
    input_geom = ST_SetSRID(ST_GeomFromText(gdf.union_all().wkt), 27700)
    overlap_area = ST_Area(
        ST_CollectionExtract(ST_Intersection(EdpExcludedAreas.geometry, input_geom), 3)
    )

    with repository.session() as session:
        version = get_active_version(session, "edp_excluded_areas")
        stmt = (
            select(EdpExcludedAreas.name)
            .where(
                EdpExcludedAreas.version == version,
                # Three filters, cheapest first. ST_Intersects is index-backed
                # and narrows candidates; ST_Relate '2********' (interiors share
                # area) drops touch-only contact without building a geometry;
                # only what survives both pays for the intersection the area
                # threshold needs — on the 31k-vertex Wensum polygon that is
                # ~93ms against ~12ms, so it must stay off the common path.
                ST_Intersects(EdpExcludedAreas.geometry, input_geom),
                ST_Relate(EdpExcludedAreas.geometry, input_geom, "2********"),
                overlap_area > CONSTANTS.MIN_OVERLAP_SQM,
            )
            .distinct()
        )
        rows = session.execute(stmt).fetchall()

    return sorted(
        {
            row.name.strip()
            if row.name and row.name.strip()
            else _UNNAMED_EXCLUDED_AREA
            for row in rows
        }
    )


class EdpIdInvalidError(Exception):
    """An intersected EDP polygon has no whole-number EDP_Id attribute."""


def _edp_id_from(attributes: dict) -> int:
    """The polygon's EDP_Id as an int, accepting a JSON number or digit text.

    Data sync QC requires a whole-number EDP_Id over 0 on every polygon, so
    anything else here is bad reference data: it is raised rather than guessed
    at, because every later request (levy, capacity) names the EDP by this id.
    """
    raw = attributes.get("EDP_Id")
    if isinstance(raw, int) and not isinstance(raw, bool) and raw > 0:
        return raw
    text = str(raw).strip() if isinstance(raw, str) else ""
    if text.isdigit() and int(text) > 0:
        return int(text)
    msg = f"EDP polygon {attributes.get('EDP_Name')!r} has no valid EDP_Id: {raw!r}"
    raise EdpIdInvalidError(msg)


def _find_intersecting_edps(
    gdf: gpd.GeoDataFrame, repository: Repository
) -> list[dict]:
    """Query PostGIS for EDP boundary areas that intersect the uploaded geometry.

    Only the name, EDP id and overlap measures are returned. The EDP and intersection
    polygons are deliberately left out: no consumer draws them, and serialising
    them (an EDP boundary runs to tens of thousands of vertices) dominated both
    the query cost and the size of the JSON carried through to the quote job.
    """
    input_union = gdf.union_all()
    input_wkt = input_union.wkt
    input_area_sqm = input_union.area

    input_geom = ST_SetSRID(ST_GeomFromText(input_wkt), 27700)
    intersection = ST_CollectionExtract(
        ST_Intersection(EdpBoundaryLayer.geometry, input_geom), 3
    )

    with repository.session() as session:
        # Without this the query spans every loaded version, so once a data sync
        # has staged v2 alongside v1 each EDP would be reported twice.
        version = get_active_version(session, "edp_boundary_layer")
        stmt = select(
            EdpBoundaryLayer.name,
            EdpBoundaryLayer.attributes,
            ST_Area(intersection).label("intersection_area_sqm"),
        ).where(
            EdpBoundaryLayer.version == version,
            ST_Intersects(EdpBoundaryLayer.geometry, input_geom),
            # Interiors share area, as in _find_intersecting_excluded_areas: an
            # EDP that only shares an edge with the boundary is not one the
            # boundary lies in.
            ST_Relate(EdpBoundaryLayer.geometry, input_geom, "2********"),
        )
        rows = session.execute(stmt).fetchall()

    results = []
    for row in rows:
        area_sqm = row.intersection_area_sqm or 0.0
        attributes = row.attributes or {}
        results.append(
            {
                "label": attributes.get("EDP_Name"),
                "edpId": _edp_id_from(attributes),
                "overlapAreaHa": round(
                    area_sqm / CONSTANTS.SQUARE_METRES_PER_HECTARE, 4
                ),
                "overlapAreaSqm": round(area_sqm, 2),
                "overlapPercentage": round((area_sqm / input_area_sqm) * 100, 2)
                if input_area_sqm > 0
                else 0.0,
            }
        )
    return results


def _is_within_edp(gdf: gpd.GeoDataFrame, repository: Repository) -> bool:
    """Return whether the whole uploaded geometry lies inside the EDP area.

    Every point of the boundary must lie within `_EDP_EDGE_TOLERANCE_M` of the
    EDP area, so an edge traced with coordinate noise stays within. Adjacent
    EDPs count together, so a boundary spanning two of them is within even
    though neither covers it alone. A boundary with no EDP at all is not
    within.
    """
    input_geom = ST_SetSRID(ST_GeomFromText(gdf.union_all().wkt), 27700)

    with repository.session() as session:
        version = get_active_version(session, "edp_boundary_layer")
        # Common case first: one EDP covers the boundary outright. Index-backed,
        # and it builds no geometry.
        covered_by_one_edp = exists().where(
            EdpBoundaryLayer.version == version,
            ST_CoveredBy(input_geom, EdpBoundaryLayer.geometry),
        )
        if session.execute(select(covered_by_one_edp)).scalar():
            return True

        # Otherwise test the boundary against the EDP area grown by the
        # tolerance. Only EDP within the tolerance of the boundary's extent can
        # be nearest to any of its points, so the EDPs are clipped to that box
        # first: growing a full-size EDP polygon is the expensive part.
        search_box = ST_Expand(ST_Envelope(input_geom), _EDP_EDGE_TOLERANCE_M)
        nearby_edp_area = select(
            ST_Union(ST_Intersection(EdpBoundaryLayer.geometry, search_box))
        ).where(
            EdpBoundaryLayer.version == version,
            ST_DWithin(EdpBoundaryLayer.geometry, input_geom, _EDP_EDGE_TOLERANCE_M),
        )
        # With no EDP nearby the union is NULL, and so is this.
        result = session.execute(
            select(
                ST_CoveredBy(
                    input_geom,
                    ST_Buffer(nearby_edp_area.scalar_subquery(), _EDP_EDGE_TOLERANCE_M),
                )
            )
        ).scalar()

    return bool(result)


def _attach_catchments(
    intersecting_edps: list[dict], gdf: gpd.GeoDataFrame, repository: Repository
) -> None:
    """Add the boundary's NN catchments to each EDP entry, in place.

    Kept separate from _find_intersecting_edps: the catchments are a property
    of the boundary, not of any one EDP, so the same list rides on every entry
    and neither query needs to know about the other.

    With no EDP there is nothing to attach to, so the query is skipped.
    """
    if not intersecting_edps:
        return
    catchments = _find_intersecting_catchments(gdf, repository)
    for edp in intersecting_edps:
        edp["catchments"] = catchments


def _build_invalid_geometry_response(
    gdf: gpd.GeoDataFrame, error_code: str, *, reopen_exterior_ring: bool
) -> JSONResponse:
    """Build the 400 response for an invalid/rejected geometry, still
    including the (invalid) boundary so the frontend can preview it.

    Args:
        gdf: Single-row GeoDataFrame holding the geometry to preview, in
            its post-validation CRS (not yet reprojected to WGS84).
        error_code: The failure code to report.
        reopen_exterior_ring: If True, remove the final (duplicate) point
            from the WGS84 exterior ring — used when the ring was only
            closed internally so GDAL could parse it, so the map shows the
            boundary exactly as unclosed as it was uploaded.
    """
    # Keep the projected geometry to compute metadata bounds/centre so
    # the frontend can still zoom the map to the (invalid) boundary.
    geom_projected = gdf.geometry.iloc[0]
    gdf = gdf.to_crs(WGS84)
    gdf = gdf.drop(columns=gdf.columns.difference(["geometry"]))
    geojson = json.loads(gdf.to_json())

    # Some rejected geometries (e.g. empty/corrupt) have no computable
    # bounds; skip metadata in that case rather than fail the response.
    boundary_metadata = None
    geom_wgs84 = gdf.geometry.iloc[0]
    if geom_projected is not None and not geom_projected.is_empty:
        boundary_metadata = _compute_boundary_metadata(geom_projected, geom_wgs84)

    if reopen_exterior_ring:
        exterior = geojson["features"][0]["geometry"]["coordinates"][0]
        if len(exterior) > 1 and exterior[0] == exterior[-1]:
            exterior.pop()

    return _make_response(
        400,
        error=error_code,
        boundary_geometry_wgs84=geojson,
        boundary_metadata=boundary_metadata,
    )


@router.post(
    "/check-boundary",
    response_model=CheckBoundaryResponse,
    response_model_by_alias=True,
    responses={
        400: {"description": "Invalid or unreadable geometry file"},
        413: {"description": "File too large"},
        422: {"description": "Boundary file has no CRS defined"},
    },
)
async def check_boundary(
    request: Request,
    geometry_file: UploadFile,
    boundary_filename: Annotated[str | None, Form()] = None,
) -> JSONResponse:
    """Check whether an uploaded geometry intersects with EDP areas.

    Supported formats:
    - .zip containing .shp (with companion .dbf, .shx, .prj files), .geojson, or .kml
    - .geojson or .json
    - .kml

    For zip uploads the caller (the backend service) passes `boundary_filename`:
    the bare filename of the entry that was selected during the backend's
    zip-safety validation step — today always a .shp, but the contract is
    format-agnostic. This service then opens that specific file rather than
    re-implementing a picking rule of its own.

    Returns the uploaded geometry as GeoJSON along with the EDPs the boundary
    lies within and any intersecting EDP exclusion zones.

    Two signals make a boundary ineligible, and both arrive as a normal 200
    with `error: null`. Consumers must check them in this order:

    1. A non-empty `intersectingExcludedAreas`: the boundary overlaps an
       exclusion zone (a buffered SSSI polygon) and must be routed to HRA.
       Sharing a zone edge exactly does not exclude; anything past it does,
       down to a centimetre.
    2. An empty `intersectingEdps`: some part of the boundary lies outside the
       EDP area. Running along the EDP's outer edge is within; crossing it is
       not, and such a boundary reports no EDPs, exactly as one entirely
       outside the EDP does.

    The order matters because an excluded boundary still lists its EDPs: the
    zones are clipped SSSI extents lying inside the EDP boundary, so the
    overlap is real, and the excluded-area page reads it for analytics.
    Gating eligibility on a non-empty `intersectingEdps` alone would route an
    excluded boundary down the EDP path instead of to HRA.
    """
    content = await geometry_file.read(_max_upload_bytes + 1)
    if len(content) > _max_upload_bytes:
        request.state.error_detail = "file_size_too_large"
        return _make_response(413, error="file_size_too_large")

    filename = geometry_file.filename or "input.geojson"
    # Both halves below are fully synchronous and slow enough to matter: parsing
    # hands the upload to GDAL, and assessment makes three PostGIS round-trips
    # through SQLAlchemy. Called directly from this async handler they would
    # block the event loop for the whole request.
    try:
        gdf = await asyncio.to_thread(
            load_boundary, content, filename, boundary_filename
        )
    except BoundaryRejectedError as rejection:
        # Logged by TraceIdMiddleware. A rejected boundary is logged as an
        # error, unlike the routine client faults around it.
        request.state.error_detail = rejection.code
        request.state.error_log_facts = rejection.facts
        request.state.error_log_level = "error"
        return await asyncio.to_thread(_build_rejection_response, rejection)

    return await asyncio.to_thread(_assess_boundary, gdf)


def _build_rejection_response(rejection: BoundaryRejectedError) -> JSONResponse:
    """Report a rejected upload, previewing the geometry when there is one."""
    if rejection.rejected_gdf is None:
        return _make_response(rejection.status_code, error=rejection.code)

    return _build_invalid_geometry_response(
        rejection.rejected_gdf,
        rejection.code,
        reopen_exterior_ring=rejection.exterior_was_unclosed,
    )


def _assess_boundary(gdf: gpd.GeoDataFrame) -> JSONResponse:
    """Find EDP/exclusion-zone intersections and build the response for an
    already-validated geometry."""
    repository = _get_repository()
    intersecting_excluded_areas = _find_intersecting_excluded_areas(gdf, repository)
    intersecting_edps = _find_intersecting_edps(gdf, repository)
    # Any breach of the EDP's outer edge takes the boundary out of the EDP's
    # scope, so it reports no EDPs and reads as not in the EDP. An excluded
    # boundary is left alone: the exclusion already makes it ineligible, and
    # it keeps its EDPs as described in the endpoint docstring.
    if (
        intersecting_edps
        and not intersecting_excluded_areas
        and not _is_within_edp(gdf, repository)
    ):
        intersecting_edps = []
    _attach_catchments(intersecting_edps, gdf, repository)

    # Extract the first Polygon/MultiPolygon geometry, stripping user-supplied
    # properties to avoid processing Personal Identifiable Information (PII).
    polygons = gdf[gdf.geometry.geom_type.isin(_VALID_GEOM_TYPES)]
    first_geom = polygons.geometry.iloc[0]
    authority, code = gdf.crs.to_authority()
    crs_urn = f"urn:ogc:def:crs:{authority}::{code}"
    geom = first_geom.__geo_interface__
    boundary_geometry_original = {
        "type": geom["type"],
        "coordinates": geom["coordinates"],
        "crs": {
            "type": "name",
            "properties": {"name": crs_urn},
        },
    }

    polygons = polygons.to_crs(WGS84)
    first_geom_wgs84 = polygons.geometry.iloc[0]
    boundary_geometry_wgs84 = first_geom_wgs84.__geo_interface__

    boundary_metadata = _compute_boundary_metadata(first_geom, first_geom_wgs84)

    return _make_response(
        boundary_geometry_original=boundary_geometry_original,
        boundary_geometry_wgs84=boundary_geometry_wgs84,
        intersecting_edps=intersecting_edps,
        intersecting_excluded_areas=intersecting_excluded_areas,
        boundary_metadata=boundary_metadata,
    )


class CompareBoundariesRequest(BaseModel):
    """Two GeoJSON boundaries: each a bare geometry, Feature or FeatureCollection.

    Coordinates are WGS84 unless the GeoJSON declares EPSG:27700 in a `crs`
    member, as `boundaryGeometryOriginal` from /check-boundary does.
    """

    model_config = ConfigDict(alias_generator=to_camel, extra="forbid", strict=True)

    boundary_original: dict[str, Any]
    boundary_new: dict[str, Any]


class CompareBoundariesResponse(_WireModel):
    """Whether two boundaries cover substantially the same land."""

    boundaries_match: bool


class BoundaryLpasRequest(BaseModel):
    """One GeoJSON boundary: a bare geometry, Feature or FeatureCollection.

    Coordinates are WGS84 unless the GeoJSON declares EPSG:27700 in a `crs`
    member, as `boundaryGeometryOriginal` from /check-boundary does.
    """

    model_config = ConfigDict(alias_generator=to_camel, extra="forbid", strict=True)

    boundary: dict[str, Any]


class BoundaryLpasResponse(_WireModel):
    """The local planning authorities a boundary overlaps, distinct and sorted."""

    lpa_names: list[str]


def _request_error(
    status_code: int,
    code: str,
    message: str,
    boundary: str | None = None,
    *,
    log_level: ClientErrorLogLevel = "warning",
) -> LoggedHTTPException:
    """Build an error that TraceIdMiddleware logs with its trace id.

    `detail` is written to the logs as well as returned, so it must never carry
    any part of the submitted geometry.
    """
    return LoggedHTTPException(
        status_code,
        {"error": code, "boundary": boundary, "message": message},
        log_level=log_level,
    )


def _boundary_error(
    status_code: int, code: str, boundary: str, facts: LogFacts
) -> LoggedHTTPException:
    """Build the error for a boundary that cannot be compared or looked up.

    It is logged as an error, as a rejected boundary is on /check-boundary.
    `facts` describe the boundary for the log line only: the app's
    HTTPException handler passes them to TraceIdMiddleware, and they are not
    returned.
    """
    message = f"{boundary} {_BOUNDARY_ERROR_MESSAGES[code]}"
    return LoggedHTTPException(
        status_code,
        {"error": code, "boundary": boundary, "message": message},
        log_facts=facts,
        log_level="error",
    )


async def _read_body(request: Request, max_bytes: int) -> bytes:
    """Read the request body, refusing to buffer more than `max_bytes`."""
    body = bytearray()
    async for chunk in request.stream():
        body += chunk
        if len(body) > max_bytes:
            raise _request_error(
                status.HTTP_413_CONTENT_TOO_LARGE,
                "request_too_large",
                f"Request body exceeds {max_bytes} bytes",
            )
    return bytes(body)


def _json_request_body(model: type[BaseModel]) -> dict[str, Any]:
    """Document a request body that a handler reads and parses itself.

    Those handlers take the raw Request, so FastAPI cannot infer the body.
    """
    return {
        "requestBody": {
            "required": True,
            "content": {
                "application/json": {"schema": model.model_json_schema(by_alias=True)}
            },
        }
    }


def _describe_request_fault(error: ErrorDetails) -> str:
    """Say what is wrong with a request, leading with the field if there is one.

    An unknown field goes unnamed: the name came from the caller, and this
    description is logged.
    """
    if error["type"] == "extra_forbidden":
        return "Unknown fields are not allowed"
    field = ".".join(str(part) for part in error["loc"])
    return f"{field}: {error['msg']}" if field else error["msg"]


def _parse_request[T: BaseModel](body: bytes, model: type[T]) -> T:
    """Validate the request, naming each fault without echoing the input.

    Parsed here rather than by FastAPI because its default 422 returns the
    submitted input, which would put the boundaries in the response and logs.
    """
    try:
        return model.model_validate_json(body)
    except ValidationError as e:
        faults = dict.fromkeys(
            _describe_request_fault(error)
            for error in e.errors(
                include_url=False, include_context=False, include_input=False
            )
        )
        raise _request_error(
            status.HTTP_400_BAD_REQUEST, "invalid_request", "; ".join(faults)
        ) from None


def _load_single_boundary(geojson: dict[str, Any], boundary: str) -> BaseGeometry:
    """Parse and validate one boundary, returning it in British National Grid.

    Applies the /check-boundary rules, plus two of its own:

    - A second polygon is refused rather than ignored, as a comparison or LPA
      lookup that left out part of a boundary could give a wrong answer.
    - Coordinates must land on the grid once projected. A legal WGS84 point can
      fall far outside it, which /check-boundary can report as outside any EDP
      but would compare here as a real place.

    Raises:
        HTTPException: If the boundary cannot be compared or looked up.
    """
    try:
        gdf, facts = load_boundary_with_facts(
            json.dumps(geojson).encode("utf-8"), "boundary.geojson"
        )
    except BoundaryRejectedError as rejection:
        raise _boundary_error(
            rejection.status_code, rejection.code, boundary, rejection.facts
        ) from None

    comparison_error = (
        "multiple_features" if len(gdf) > 1 else validate_coordinate_range(gdf)
    )
    if comparison_error:
        raise _boundary_error(400, comparison_error, boundary, facts)

    return gdf.geometry.iloc[0]


def _compare_boundaries(body: CompareBoundariesRequest) -> CompareBoundariesResponse:
    """Measure how much of two boundaries is common to both."""
    original = _load_single_boundary(body.boundary_original, _BOUNDARY_ORIGINAL)
    new = _load_single_boundary(body.boundary_new, _BOUNDARY_NEW)

    overlap_ratio = original.intersection(new).area / original.union(new).area
    boundaries_match = overlap_ratio >= _MIN_BOUNDARY_MATCH_RATIO

    # The ratio is logged because the response carries only the verdict: it is
    # what shows why a comparison went the way it did, and how near the limit.
    logger.info(
        "Compared boundaries: match=%s overlap_ratio=%.4f threshold=%.2f "
        "original_area_ha=%.4f new_area_ha=%.4f",
        boundaries_match,
        overlap_ratio,
        _MIN_BOUNDARY_MATCH_RATIO,
        original.area / CONSTANTS.SQUARE_METRES_PER_HECTARE,
        new.area / CONSTANTS.SQUARE_METRES_PER_HECTARE,
    )
    return CompareBoundariesResponse(boundaries_match=boundaries_match)


@router.post(
    "/compare-boundaries",
    response_model_by_alias=True,
    openapi_extra=_json_request_body(CompareBoundariesRequest),
    responses={
        400: {"description": "Malformed request, or a boundary is invalid"},
        413: {"description": "Request body too large"},
        422: {"description": "A boundary uses an unsupported CRS"},
    },
)
async def compare_boundaries(request: Request) -> CompareBoundariesResponse:
    """Report whether two boundaries cover substantially the same land.

    They match when at least 95% of their combined area is common to both.
    Neither is checked against EDP areas, and nothing is stored.
    """
    body = _parse_request(
        await _read_body(request, _max_compare_body_bytes), CompareBoundariesRequest
    )
    return await asyncio.to_thread(_compare_boundaries, body)


def _find_boundary_lpas(body: BoundaryLpasRequest) -> BoundaryLpasResponse:
    """Look up the LPAs for one boundary."""
    geometry = _load_single_boundary(body.boundary, _BOUNDARY)
    gdf = gpd.GeoDataFrame(geometry=[geometry], crs="EPSG:27700")
    try:
        lpa_names = find_intersecting_lpas(gdf, _get_repository())
    except UnnamedLpaError:
        # Logged with the row ids where it was raised. A 500, not a client
        # error: the boundary is fine, the LPA data is not.
        raise _request_error(
            status.HTTP_500_INTERNAL_SERVER_ERROR,
            "unnamed_lpa",
            "An LPA the boundary overlaps has no name",
            log_level="error",
        ) from None
    return BoundaryLpasResponse(lpa_names=lpa_names)


@router.post(
    "/boundary-lpas",
    response_model_by_alias=True,
    openapi_extra=_json_request_body(BoundaryLpasRequest),
    responses={
        400: {"description": "Malformed request, or the boundary is invalid"},
        413: {"description": "Request body too large"},
        422: {"description": "The boundary uses an unsupported CRS"},
        500: {"description": "An LPA the boundary overlaps has no name"},
    },
)
async def boundary_lpas(request: Request) -> BoundaryLpasResponse:
    """Return the names of the local planning authorities a boundary overlaps.

    Any shared area counts; an LPA that only shares an edge with the boundary
    does not. The list is empty when no LPA overlaps the boundary. Nothing is
    stored.
    """
    body = _parse_request(
        await _read_body(request, _max_boundary_lpas_body_bytes), BoundaryLpasRequest
    )
    return await asyncio.to_thread(_find_boundary_lpas, body)
