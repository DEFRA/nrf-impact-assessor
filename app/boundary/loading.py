"""Reading and validating boundaries, shared by the boundary endpoints.

`load_boundary` turns raw bytes into a validated GeoDataFrame in British National
Grid, or raises `BoundaryRejectedError`. It knows nothing of HTTP responses: each
endpoint reports a rejection in its own format.
"""

import json
import tempfile
import zipfile
from collections.abc import Iterable
from io import BytesIO
from pathlib import Path

import geopandas as gpd
import shapely
from pyproj import CRS
from pyproj.exceptions import CRSError
from shapely.geometry import Polygon
from shapely.geometry.base import BaseGeometry

from app.boundary.validation import (
    coordinates_look_projected,
    validate_coordinate_range,
    validate_geometry,
)
from app.common.errors import LogFacts
from nrf_impact_core.spatial.crs import SUPPORTED_CRS
from nrf_impact_core.spatial.utils import UnsupportedCRSError, ensure_crs

WGS84 = "EPSG:4326"
_WGS84_CRS = CRS(WGS84)

_EXT_GEOJSON = ".geojson"
_EXT_JSON = ".json"
_EXT_KML = ".kml"
_EXT_ZIP = ".zip"
_GEOJSON_EXTENSIONS = frozenset({_EXT_GEOJSON, _EXT_JSON})
# How each format is named in the logs. A file name comes from the caller, so
# any other suffix is logged as "other" rather than as given.
_FORMAT_LABELS = {
    _EXT_GEOJSON: "geojson",
    _EXT_JSON: "json",
    _EXT_KML: "kml",
    _EXT_ZIP: "zip",
    ".shp": "shp",
}
_SUPPORTED_EXTENSIONS = frozenset({_EXT_ZIP, _EXT_GEOJSON, _EXT_JSON, _EXT_KML})

# A closed ring needs three distinct points and the one that closes it.
_MIN_RING_POINTS = 4

# Zip-bomb limits (CWE-409). The upload size cap only bounds the compressed
# body, and deflate compresses repetitive data ~1000:1, so a ~2 MB zip could
# otherwise write ~2 GB to disk per request. Legitimate shapefile trios are a
# few hundred KB, so 50 MB / 100 entries has ample headroom.
_MAX_ZIP_ENTRIES = 100
_MAX_ZIP_UNCOMPRESSED_BYTES = 50 * 1024 * 1024


class BoundaryFileError(ValueError):
    """A file that cannot be read, its message being the failure code.

    Only these reach a caller as a code: any other error out of a library
    carries a message of its own, which must not be returned or logged as one.
    """


class BoundaryRejectedError(Exception):
    """A boundary that cannot be used, for each endpoint to report in its own way.

    Attributes:
        status_code: HTTP status for the rejection.
        code: Failure code, shared across the boundary endpoints.
        rejected_gdf: The geometry, when it was read far enough to be previewed.
        exterior_was_unclosed: The exterior ring was closed only so GDAL could
            parse it, so a preview must show it open again.
        facts: What was learnt of the file before it was rejected, for the
            logs. See `describe_boundary`.
    """

    def __init__(
        self,
        status_code: int,
        code: str,
        *,
        rejected_gdf: gpd.GeoDataFrame | None = None,
        exterior_was_unclosed: bool = False,
    ) -> None:
        super().__init__(code)
        self.status_code = status_code
        self.code = code
        self.rejected_gdf = rejected_gdf
        self.exterior_was_unclosed = exterior_was_unclosed
        self.facts: LogFacts = {}


def describe_boundary(gdf: gpd.GeoDataFrame) -> LogFacts:
    """Describe a boundary's shape for the logs, without saying where it is.

    A boundary marks a real site, often before its planning application is
    public, so no coordinate, extent or area is given.
    """
    geometry = gdf.geometry
    geometry_types = sorted(set(geometry.geom_type.dropna()))
    return {
        "geometry": ",".join(geometry_types) or "none",
        "features": len(gdf),
        "vertices": int(shapely.get_num_coordinates(geometry.values).sum()),
        "has_z": bool(geometry.has_z.any()),
    }


def _crs_label(crs: CRS | None) -> str:
    """Name a CRS by its registry code alone.

    A .prj or `crs` member can hold any text, so it is never logged as given.
    """
    if crs is None:
        return "none"
    authority = crs.to_authority()
    return f"{authority[0]}:{authority[1]}" if authority else "unregistered"


def _validate_extension(filename: str) -> str:
    """Validate the file extension and return it.

    Only used for control flow (comparisons), never in path construction.
    """
    suffix = Path(filename).suffix.lower()
    if suffix not in _SUPPORTED_EXTENSIONS:
        code = "unsupported_file_type"
        raise BoundaryFileError(code)
    return suffix


def _write_to_temp(content: bytes, tmpdir: Path, suffix: str) -> Path:
    """Write content to a system-generated temporary file.

    Uses tempfile.NamedTemporaryFile so the path is entirely OS-generated
    with no user-controlled data in the filename.
    """
    with tempfile.NamedTemporaryFile(dir=tmpdir, suffix=suffix, delete=False) as tmp:
        tmp.write(content)
        return Path(tmp.name)


def _case_insensitive_member(node: object, key: str) -> object:
    """A JSON object's member, looked up without regard to case, as GDAL does.

    Raises:
        UnsupportedCRSError: If members differing only in case hold different
            values, as `"CRS": null` beside a `"crs"` naming EPSG:3857 does:
            which one GDAL reads is not ours to guess, so a declared CRS
            could otherwise be ignored.
    """
    if not isinstance(node, dict):
        return None
    values = [value for name, value in node.items() if name.lower() == key]
    if any(value != values[0] for value in values[1:]):
        msg = f"Conflicting {key!r} members that differ only in case"
        raise UnsupportedCRSError(msg)
    return values[0] if values else None


def _declared_crs_name(document: object) -> str | None:
    """The CRS a GeoJSON document declares in its `crs` member, if any.

    GDAL honours both forms of the deprecated member: a named CRS,
    `{"type": "name", "properties": {"name": "urn:ogc:def:crs:EPSG::27700"}}`,
    and the older `{"type": "EPSG", "properties": {"code": 27700}}`, which is
    returned here as "EPSG:27700". Like GDAL, it ignores the case of keys and
    of the type, and takes a code of 27700.0 for 27700.
    """
    crs = _case_insensitive_member(document, "crs")
    properties = _case_insensitive_member(crs, "properties")
    if not isinstance(properties, dict):
        return None
    crs_type = _case_insensitive_member(crs, "type")
    if isinstance(crs_type, str) and crs_type.lower() == "epsg":
        return _epsg_code_name(_case_insensitive_member(properties, "code"))
    name = _case_insensitive_member(properties, "name")
    return name if isinstance(name, str) else None


def _epsg_code_name(code: object) -> str | None:
    """Name an EPSG code given as a whole number, or as digits in a string."""
    if isinstance(code, bool):
        return None
    if isinstance(code, float) and code.is_integer():
        code = int(code)
    if isinstance(code, int) or (isinstance(code, str) and code.isdigit()):
        return f"EPSG:{code}"
    return None


def _horizontal_crs(crs: CRS) -> CRS:
    """The CRS a boundary is in once any height is dropped.

    The 2D part of a 3D CRS can come back unnamed: that of OGC:CRS84h has no
    EPSG code, though it is OGC:CRS84. WGS84 in either axis order becomes
    EPSG:4326, as GDAL reads a declared OGC:CRS84, so the range check and
    the allowlist judge it as they judge EPSG:4326.
    """
    crs_2d = crs.to_2d()
    if crs_2d.to_epsg() != 4326 and crs_2d.equals(_WGS84_CRS, ignore_axis_order=True):
        return _WGS84_CRS
    return crs_2d


def _parse_geojson(content: bytes, ext: str) -> object | None:
    """Parse a GeoJSON/JSON upload once, for every check that reads its JSON.

    Returns None for any other format, and for text that is not JSON at all:
    GDAL rejects that itself. The raw JSON has not been vetted, so a number too
    long to parse or nesting too deep raises `ValueError` or `RecursionError`
    for the caller to report as unreadable.
    """
    if ext not in _GEOJSON_EXTENSIONS:
        return None
    try:
        return json.loads(content)
    except json.JSONDecodeError, UnicodeDecodeError:
        return None


def _crs_member_label(value: object) -> str:
    """Name what one `crs` member declares, for the logs, as `_crs_label` does."""
    if value is None:
        return "null"
    try:
        name = _declared_crs_name({"crs": value})
    except UnsupportedCRSError:
        return "conflicting"
    if name is None:
        return "undeclared"
    try:
        return _crs_label(CRS(name))
    except CRSError:
        return "unrecognised"


def _check_declared_geojson_crs(document: object | None, facts: LogFacts) -> bool:
    """Reject a GeoJSON/JSON document that declares an unresolvable CRS.

    GDAL honours a valid, resolvable "crs" member on read, but when the
    declared CRS name can't be resolved at all (e.g. an EPSG code that
    doesn't exist) it silently falls back to assuming WGS84 — as GeoJSON
    (RFC 7946) deprecated the "crs" member and mandates WGS84 by default —
    rather than surfacing an error. That leaves the file's real coordinates
    misread as WGS84, so it fails a later, unrelated validation check
    instead of a CRS one. We check the declared CRS ourselves before
    handing the file to geopandas, so an unresolvable CRS is rejected with
    the correct CRS error instead.

    Args:
        document: The parsed JSON, or None if there is none to check.
        facts: Collects what is learnt of the declared CRS, for the logs.

    Returns:
        Whether the document declares its CRS. Without a `crs` member GDAL
        reads the coordinates as WGS84, as RFC 7946 says, so the CRS is assumed
        rather than known.

    Raises:
        UnsupportedCRSError: If a declared CRS is present but unrecognised
            or not in SUPPORTED_CRS.
    """
    if document is None:
        return False

    try:
        crs_name = _declared_crs_name(document)
    except UnsupportedCRSError:
        facts["crs"] = "conflicting"
        # Say what each of the clashing members declares, never what they hold.
        facts["crs_declared"] = ",".join(
            _crs_member_label(value)
            for name, value in document.items()
            if name.lower() == "crs"
        )
        raise
    if crs_name is None:
        return False

    try:
        crs = CRS(crs_name)
    except CRSError as e:
        facts["crs"] = "unrecognised"
        msg = f"Unrecognised coordinate reference system: {e}"
        raise UnsupportedCRSError(msg) from e
    facts["crs"] = _crs_label(crs)
    # A height is dropped later (see _flatten_to_2d), so a 3D CRS is judged by
    # its 2D part: EPSG:4979 (3D WGS84) as EPSG:4326.
    epsg = _horizontal_crs(crs).to_epsg()

    # A resolvable CRS with no EPSG mapping (e.g. OGC:CRS84, the RFC 7946
    # canonical GeoJSON CRS) is left for GDAL/ensure_crs to normalise —
    # only a name that fails to resolve at all is rejected here.
    if epsg is not None and epsg not in SUPPORTED_CRS:
        msg = f"Unsupported coordinate reference system: EPSG:{epsg}"
        raise UnsupportedCRSError(msg)
    return True


def _iter_polygon_geometries(node):
    """Yield each Polygon geometry dict found in a GeoJSON Geometry,
    Feature, or FeatureCollection."""
    if not isinstance(node, dict):
        return

    node_type = node.get("type")
    if node_type == "FeatureCollection":
        for feature in node.get("features") or []:
            yield from _iter_polygon_geometries(feature)
    elif node_type == "Feature":
        yield from _iter_polygon_geometries(node.get("geometry"))
    elif node_type == "GeometryCollection":
        for geometry in node.get("geometries") or []:
            yield from _iter_polygon_geometries(geometry)
    elif node_type == "Polygon":
        yield node


def _close_unclosed_rings(
    document: object | None, content: bytes
) -> tuple[bytes, bool]:
    """Close any unclosed ring (exterior or interior/hole) in every Polygon
    geometry in a GeoJSON/JSON file's raw bytes.

    GDAL silently closes unclosed rings on read (RFC 7946 requires closed
    rings) rather than surfacing an error — even with
    OGR_GEOMETRY_ACCEPT_UNCLOSED_RING=NO it just drops the ring, producing a
    valid-but-empty geometry with no way to tell what went wrong. We close
    rings ourselves first so GDAL/validate_geometry can parse and check the
    shape normally.

    Only the *exterior* ring's closure state is reported back. An unclosed
    interior ring (hole) is still closed here so GDAL can parse the
    geometry, but is left to be reported via the normal geometry_has_holes
    validation error rather than unclosed_ring — the single-ring preview
    built for unclosed_ring can't represent "a hole was unclosed" without
    fabricating a break in an exterior ring that was never actually broken.

    Args:
        document: The parsed `content`, or None if it is not GeoJSON. Rings
            are closed in it in place.
        content: The raw bytes `document` was parsed from.

    Returns:
        A (content, exterior_was_unclosed) tuple. `content` reflects any
        ring closures (exterior or interior); `exterior_was_unclosed`
        reflects only the exterior ring.
    """
    if document is None:
        return content, False

    any_ring_closed = False
    exterior_was_unclosed = False
    for polygon in _iter_polygon_geometries(document):
        for index, ring in enumerate(polygon.get("coordinates") or []):
            if isinstance(ring, list) and len(ring) >= 2 and ring[0] != ring[-1]:
                ring.append(ring[0])
                any_ring_closed = True
                if index == 0:
                    exterior_was_unclosed = True

    if not any_ring_closed:
        return content, False

    return json.dumps(document).encode("utf-8"), exterior_was_unclosed


def _read_geometry(
    content: bytes,
    filename: str,
    tmpdir: Path,
    facts: LogFacts,
    boundary_filename: str | None = None,
    *,
    declares_crs: bool = False,
) -> tuple[gpd.GeoDataFrame, bool]:
    """Read a geometry file from uploaded bytes into a GeoDataFrame.

    Supports .geojson, .json, .kml, and .zip (containing .shp, .geojson, or .kml).

    Args:
        content: Raw file bytes.
        filename: Original filename (used for extension detection).
        tmpdir: Temporary directory to write files into.
        facts: Collects what is learnt of a zip's contents, for the logs.
        boundary_filename: Bare filename (no directory) of the entry inside
            `filename` that should be used when `filename` is a zip — today
            always a .shp selected by the backend during zip validation, but
            the parameter is deliberately format-agnostic so future bundled
            formats can flow through the same contract. Ignored for non-zip
            uploads.
        declares_crs: Whether a GeoJSON upload has a `crs` member, which the
            caller has already found. A GeoJSON inside a zip is checked here.

    Returns:
        The uploaded geometries, and whether their CRS is known rather than
        assumed. Only GeoJSON without a `crs` member is assumed (to be WGS84):
        KML is WGS84 by definition, and a shapefile's CRS comes from its .prj,
        so one without is unknown rather than assumed.

    Raises:
        UnsupportedCRSError: If GeoJSON inside a zip declares a CRS that is
            unrecognised or not supported.
        BoundaryFileError: If the file format is unsupported or unreadable.
    """
    ext = _validate_extension(filename)

    try:
        if ext in _GEOJSON_EXTENSIONS:
            return gpd.read_file(BytesIO(content)), declares_crs
        if ext == _EXT_KML:
            return gpd.read_file(BytesIO(content), driver="KML"), True
        zip_path = _write_to_temp(content, tmpdir, _EXT_ZIP)
        read_path = _extract_zip(zip_path, tmpdir, boundary_filename)
        inner_ext = read_path.suffix.lower()
        facts["format"] = f"zip:{_FORMAT_LABELS.get(inner_ext, 'other')}"
        if inner_ext in _GEOJSON_EXTENSIONS:
            inner_declares_crs = _check_zipped_geojson_crs(
                read_path.read_bytes(), inner_ext, facts
            )
            return gpd.read_file(read_path), inner_declares_crs
        gdf = gpd.read_file(read_path)
        return gdf, gdf.crs is not None
    except UnsupportedCRSError, BoundaryFileError:
        raise
    except Exception as e:
        code = "unreadable_geometry_file"
        raise BoundaryFileError(code) from e


def _check_zipped_geojson_crs(content: bytes, ext: str, facts: LogFacts) -> bool:
    """Check the CRS a zipped GeoJSON declares, as a bare upload's is checked.

    The raw JSON has not been vetted, so it fails as a bare upload does: a
    member of the wrong type, a number too long to parse or nesting too deep
    makes the file unreadable, rather than leaking Python's message as the
    error code.

    Returns:
        Whether the GeoJSON declares its CRS.

    Raises:
        UnsupportedCRSError: As `_check_declared_geojson_crs`.
        BoundaryFileError: `unreadable_geometry_file`.
    """
    try:
        return _check_declared_geojson_crs(_parse_geojson(content, ext), facts)
    except UnsupportedCRSError:
        raise
    except (TypeError, ValueError, RecursionError) as e:
        code = "unreadable_geometry_file"
        raise BoundaryFileError(code) from e


def _check_zip_limits(members: list[zipfile.ZipInfo]) -> None:
    """Reject an archive that would explode on extraction (CWE-409).

    Both checks read the sizes declared in the zip's central directory, so
    they cost no decompression. zipfile itself never writes more per entry
    than that declared size — an archive that under-reports is truncated and
    fails to read rather than amplified — so capping the declared totals caps
    what extraction can write.

    Raises:
        ValueError: `zip_too_many_files` or `zip_total_too_large`.
    """
    if len(members) > _MAX_ZIP_ENTRIES:
        code = "zip_too_many_files"
        raise BoundaryFileError(code)
    if sum(member.file_size for member in members) > _MAX_ZIP_UNCOMPRESSED_BYTES:
        code = "zip_total_too_large"
        raise BoundaryFileError(code)


def _extract_zip(
    zip_path: Path, tmpdir: Path, boundary_filename: str | None = None
) -> Path:
    """Extract a zip archive and return the path to the geometry file inside.

    If `boundary_filename` is supplied (the normal case when called from the
    backend), we locate that exact entry inside the extracted zip and use it.
    Otherwise we fall back to picking the first .shp / .geojson / .kml found
    by glob — this path is only exercised by direct callers of the IA that
    don't know which file to ask for.
    """
    extract_dir = tmpdir / "extracted"
    extract_dir.mkdir()
    with zipfile.ZipFile(zip_path, "r") as zf:
        members = zf.infolist()
        _check_zip_limits(members)
        for member in members:
            member_path = (extract_dir / member.filename).resolve()
            if not member_path.is_relative_to(extract_dir.resolve()):
                code = "zip_unsafe_path"
                raise BoundaryFileError(code)
        zf.extractall(extract_dir)

    if boundary_filename:
        return _locate_named_entry(extract_dir, boundary_filename)

    shp_files = list(extract_dir.glob("**/*.shp"))
    geojson_files = list(extract_dir.glob("**/*.geojson"))
    kml_files = list(extract_dir.glob("**/*.kml"))

    if shp_files:
        return _check_shapefile_companions(shp_files[0])
    if geojson_files:
        return geojson_files[0]
    if kml_files:
        return kml_files[0]

    code = "zip_missing_shapefile"
    raise BoundaryFileError(code)


def _locate_named_entry(extract_dir: Path, boundary_filename: str) -> Path:
    """Find a specific file inside the extracted zip, matched by bare filename.

    We match on the filename only (not the full in-zip path) so the backend
    doesn't need to know whether entries were at the top level or nested in a
    subdirectory. Case-insensitive because zip tools on Windows/macOS routinely
    mangle extension casing.
    """
    lowered = boundary_filename.lower()
    candidates = [
        p for p in extract_dir.glob("**/*") if p.name.lower() == lowered and p.is_file()
    ]
    if not candidates:
        code = "boundary_file_not_found_in_zip"
        raise BoundaryFileError(code)
    # Multiple matches would mean the same filename appears in two different
    # subdirectories — ambiguous, so refuse rather than guess.
    if len(candidates) > 1:
        code = "zip_ambiguous_filename"
        raise BoundaryFileError(code)
    entry = candidates[0]
    # Shapefiles still need their sibling .dbf / .shx in the same directory.
    if entry.suffix.lower() == ".shp":
        return _check_shapefile_companions(entry)
    return entry


def _check_shapefile_companions(shp_path: Path) -> Path:
    """Verify a .shp has its required .dbf/.shx siblings in the same directory."""
    stem = shp_path.stem
    shp_dir = shp_path.parent
    missing = [
        ext for ext in (".dbf", ".shx") if not (shp_dir / f"{stem}{ext}").exists()
    ]
    if missing:
        code = "zip_missing_shapefile_parts"
        raise BoundaryFileError(code)
    return shp_path


def _flatten_to_2d(gdf: gpd.GeoDataFrame) -> gpd.GeoDataFrame:
    """Drop any height from the boundary and from its CRS.

    KML always carries a height (`lon,lat,height`), and GeoJSON may. GDAL reads
    3D GeoJSON with no `crs` member as EPSG:4979 (3D WGS84), which ensure_crs()
    rejects, and a 3D boundary returned by /check-boundary comes back to
    /compare-boundaries as 3D GeoJSON. Boundaries are areas, so the height is
    never used.
    """
    if gdf.crs is not None and len(gdf.crs.axis_info) > 2:
        gdf = gdf.set_crs(_horizontal_crs(gdf.crs), allow_override=True)
    if gdf.geometry.has_z.any():
        flattened = [_polygon_to_2d(geometry) for geometry in gdf.geometry]
        gdf = gdf.set_geometry(gpd.GeoSeries(flattened, index=gdf.index, crs=gdf.crs))
    return gdf


def _polygon_to_2d(geometry: BaseGeometry | None) -> BaseGeometry | None:
    """Drop a geometry's height without inventing duplicate vertices.

    Two consecutive points at the same place but different heights, such as a
    wall's foot and top, are distinct in 3D but one point in 2D: only the first
    is kept, so dropping the height does not turn them into duplicate_vertices.
    Points repeated with the same height were repeated in the upload, and stay
    for validate_geometry to report. A ring that would be left too short to be
    a polygon is flattened as it is, for validation to reject.
    """
    if geometry is None or geometry.geom_type != "Polygon" or not geometry.has_z:
        return None if geometry is None else shapely.force_2d(geometry)
    rings = [geometry.exterior, *geometry.interiors]
    flattened = [_ring_to_2d(ring.coords) for ring in rings]
    if any(len(ring) < _MIN_RING_POINTS for ring in flattened):
        return shapely.force_2d(geometry)
    return Polygon(flattened[0], flattened[1:])


def _ring_to_2d(coords: Iterable[tuple[float, ...]]) -> list[tuple[float, float]]:
    """A ring's points without heights, merging any that differed only in height."""
    points: list[tuple[float, float]] = []
    previous: tuple[float, ...] | None = None
    for point in coords:
        is_same_place_other_height = (
            previous is not None and point[:2] == previous[:2] and point != previous
        )
        if not is_same_place_other_height:
            points.append((point[0], point[1]))
        previous = point
    return points


def load_boundary(
    content: bytes, filename: str, boundary_filename: str | None = None
) -> gpd.GeoDataFrame:
    """Read a boundary file, resolve its CRS, and validate it.

    Synchronous and slow enough to matter, as parsing goes through GDAL and may
    write to disk: async callers must run it in a worker thread.

    Args:
        content: Raw file bytes.
        filename: Original filename, whose extension selects the format.
        boundary_filename: Bare filename of the entry to read from a zip. See
            `_read_geometry`.

    Returns:
        The boundary in British National Grid.

    Raises:
        BoundaryRejectedError: If the boundary cannot be used. Its `facts` say
            what was learnt of the file first.
    """
    gdf, _ = load_boundary_with_facts(content, filename, boundary_filename)
    return gdf


def load_boundary_with_facts(
    content: bytes, filename: str, boundary_filename: str | None = None
) -> tuple[gpd.GeoDataFrame, LogFacts]:
    """Read a boundary as `load_boundary` does, with what was learnt of the file.

    A caller that rejects the boundary on grounds of its own can log the facts
    as they were when the file was read: once loaded, the boundary has lost its
    format and CRS, and any height.

    Returns:
        The boundary in British National Grid, and the facts about the file as
        read. See `describe_boundary`.

    Raises:
        BoundaryRejectedError: As `load_boundary`.
    """
    ext = Path(filename).suffix.lower()
    facts: LogFacts = {"format": _FORMAT_LABELS.get(ext, "other")}
    try:
        gdf = _load_boundary(content, filename, boundary_filename, ext, facts)
    except BoundaryRejectedError as rejection:
        rejection.facts = facts
        raise
    return gdf, facts


def _load_boundary(
    content: bytes,
    filename: str,
    boundary_filename: str | None,
    ext: str,
    facts: LogFacts,
) -> gpd.GeoDataFrame:
    """Do the work of `load_boundary`, noting in `facts` what it learns."""

    # These read the raw JSON before GDAL has vetted it, so anything can turn up:
    # a member of the wrong type, a number too long to parse, or nesting too deep
    # to walk. It is parsed once, for both.
    try:
        document = _parse_geojson(content, ext)
        declares_crs = _check_declared_geojson_crs(document, facts)
        content, exterior_was_unclosed = _close_unclosed_rings(document, content)
    except UnsupportedCRSError:
        raise BoundaryRejectedError(422, "unsupported_crs") from None
    except TypeError, ValueError, RecursionError:
        raise BoundaryRejectedError(400, "unreadable_geometry_file") from None

    try:
        with tempfile.TemporaryDirectory() as tmpdir:
            gdf, is_crs_known = _read_geometry(
                content,
                filename,
                Path(tmpdir),
                facts,
                boundary_filename,
                declares_crs=declares_crs,
            )
    except UnsupportedCRSError:
        raise BoundaryRejectedError(422, "unsupported_crs") from None
    except BoundaryFileError as e:
        raise BoundaryRejectedError(400, str(e)) from None

    # GDAL reads more forms of the crs member than _declared_crs_name does: any
    # case of its keys, a code of 27700.0. Whatever form it took, a CRS other
    # than WGS84 came from the file, so only WGS84 can have been assumed.
    is_crs_known = is_crs_known or (
        gdf.crs is not None and _horizontal_crs(gdf.crs).to_epsg() != 4326
    )

    facts["crs"] = _crs_label(gdf.crs)
    facts["crs_assumed"] = not is_crs_known
    facts.update(describe_boundary(gdf))

    gdf = _flatten_to_2d(gdf)

    # Must run before ensure_crs()/reprojection: out-of-domain coordinates
    # pass geometry validation unnoticed and only surface later as a
    # reprojection crash (see validate_coordinate_range).
    coordinate_range_error = validate_coordinate_range(gdf)
    if coordinate_range_error:
        # Under an assumed WGS84, coordinates that no degree value could take
        # are projected ones, such as BNG, in a file that does not say so. A
        # value just past the range, a longitude of 181, is a slip in a file
        # that is plainly meant as WGS84, and is reported as such.
        if not is_crs_known and coordinates_look_projected(gdf):
            raise BoundaryRejectedError(422, "missing_crs")
        raise BoundaryRejectedError(400, coordinate_range_error)

    return _validate_boundary(gdf, exterior_was_unclosed)


def _validate_boundary(
    gdf: gpd.GeoDataFrame, exterior_was_unclosed: bool
) -> gpd.GeoDataFrame:
    """Reproject a boundary to British National Grid and validate its geometry.

    Raises:
        BoundaryRejectedError: If the CRS or the geometry cannot be used.
    """
    try:
        gdf = ensure_crs(gdf)
    except UnsupportedCRSError:
        raise BoundaryRejectedError(422, "unsupported_crs") from None
    except ValueError:
        raise BoundaryRejectedError(422, "missing_crs") from None

    if gdf.empty:
        raise BoundaryRejectedError(400, "no_polygon_found")

    validation_error = validate_geometry(gdf)

    # Only report unclosed_ring in place of another validation error when
    # the exterior ring itself needed closing — an unclosed hole is left
    # for geometry_has_holes to report instead (see _close_unclosed_rings).
    # A MultiPolygon (already rejected as unsupported_geometry_type) also
    # can't be safely re-opened using the single-ring logic below.
    report_unclosed_ring = (
        exterior_was_unclosed and gdf.geometry.iloc[0].geom_type == "Polygon"
    )

    if report_unclosed_ring or validation_error:
        error_code = "unclosed_ring" if report_unclosed_ring else validation_error
        raise BoundaryRejectedError(
            400,
            error_code,
            rejected_gdf=gdf,
            exterior_was_unclosed=report_unclosed_ring,
        )

    return gdf
