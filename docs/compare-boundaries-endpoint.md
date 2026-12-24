# Compare boundaries endpoint

`POST /compare-boundaries` reports whether two red line boundaries cover substantially the same land. It is read-only and makes no database calls, so it needs no EDP data. Code: `app/boundary/router.py`, with boundary reading and validation shared with `/check-boundary` in `app/boundary/loading.py`.

## Request

```
POST /compare-boundaries
x-api-key: <IMPACT_ASSESSOR_API_KEY>
Content-Type: application/json

{
  "boundaryOriginal": <GeoJSON>,
  "boundaryNew": <GeoJSON>
}
```

Both fields are required and unknown keys are rejected, though not named in the error, as the name is logged and could hold anything. Each boundary can be a bare geometry, a Feature or a FeatureCollection holding one polygon, so a 2D geometry returned by `/check-boundary` can be passed straight in.

Coordinates are WGS84 unless the GeoJSON declares EPSG:27700 in a `crs` member. The two boundaries can use different coordinate systems. A height on each point is dropped, so a 3D CRS is accepted for its 2D part: EPSG:4979 as EPSG:4326, for example.

The body is limited to twice `max_upload_bytes` (4 MB by default).

## Response

```json
{ "boundariesMatch": true }
```

Boundaries match when at least 95% of their combined area is common to both (intersection ÷ union, `>= 0.95`, measured in EPSG:27700). The result is the same whichever boundary is passed first. Only the verdict is returned; the ratio is in the logs.

What that allows on a 1 ha square site:

| Change | Ratio | Match |
| --- | --- | --- |
| Grows by 5% | 95.2% | Yes |
| Shrinks by 5% | 95.0% | Yes |
| Moves 2 m sideways (2%) | 96.1% | Yes |
| Moves 3 m sideways (3%) | 94.2% | No |
| Grows by 6% | 94.3% | No |

The tolerance is a share of the site, so a larger site can gain more land and still match.

## Errors

Errors use the standard FastAPI `detail` member:

```json
{
  "detail": {
    "error": "geometry_has_holes",
    "boundary": "boundaryNew",
    "message": "boundaryNew must not contain holes"
  }
}
```

Branch on `error`; `message` is for logs and developers and may be reworded. `boundary` names the boundary at fault, or is `null` when the fault is with the request as a whole. `boundaryOriginal` is checked first, and only the first problem is reported. Codes shared with `/check-boundary` mean the same thing there.

| Status | `error` | Meaning |
| --- | --- | --- |
| 400 | `invalid_request` | Body is not JSON, or a field is missing, unknown or not an object |
| 400 | `unreadable_geometry_file` | Boundary cannot be read as GeoJSON |
| 400 | `no_polygon_found` | No features, or an empty polygon |
| 400 | `multiple_features` | More than one feature; comparing only the first could report a false match |
| 400 | `invalid_geometry` | Feature with a missing geometry |
| 400 | `unsupported_geometry_type` | Anything but a single Polygon, including MultiPolygon |
| 400 | `unclosed_ring` | Outer ring does not end on its first point |
| 400 | `self_intersecting_geometry` | Edges cross, or the polygon has collapsed to a line |
| 400 | `geometry_has_holes` | Polygon has interior rings |
| 400 | `duplicate_vertices` | The same point appears twice in a row |
| 400 | `coordinates_out_of_range` | Coordinates fall outside Great Britain, or outside the range of the CRS. With no `crs` member this covers a slip in degrees, such as a longitude of 181 |
| 413 | `request_too_large` | Body is over the limit |
| 422 | `missing_crs` | Boundary declares no CRS and its coordinates are too large to be degrees at all (beyond ±360 for x or ±180 for y), which means projected coordinates such as BNG without a `crs` member |
| 422 | `unsupported_crs` | Boundary declares a CRS that is unrecognised, or whose 2D part is not EPSG:4326 or EPSG:27700 |

A missing or wrong `x-api-key` returns 401 from the shared auth dependency.

## Logging

No log line carries coordinates or GeoJSON.

| Event | Level | Logger | Content |
| --- | --- | --- | --- |
| Compared | INFO | `app.boundary.router` | `match`, `overlap_ratio`, `threshold`, `original_area_ha`, `new_area_ha` |
| Boundary rejected, 4xx | ERROR | `app.common.tracing` | Status, method, path and `detail`, then facts about the rejected boundary in brackets |
| Request rejected (`invalid_request`, `request_too_large`, 401) | WARNING | `app.common.tracing` | Status, method, path and `detail` |

The facts are logged, never returned, and say nothing of where the boundary lies: `format`, `crs` (a registry code such as `EPSG:4326`, or `none`, `unrecognised` or `conflicting`, never the text the file gave), `crs_declared` (for `conflicting`, what each case variant of the `crs` member declares, such as `null,EPSG:3857`), `crs_assumed` (no `crs` member, so read as WGS84), `geometry`, `features`, `vertices` and `has_z`. Only what was learnt before the rejection is given, so a CRS rejected before the file is read has no geometry facts. `/check-boundary` logs the same facts after its error code.

Each rejection is logged once, by `TraceIdMiddleware`, so the handler adds no line of its own. The middleware adds no line for an unhandled exception: that returns a 500 and is logged by the ASGI server.

`ExtraFieldsFilter` adds the `x-cdp-request-id` trace id to every line, so a request can be followed from the calling service. Lines logged once the response is ready, such as the access line, also carry `http.response.status_code` and `http.response.response_time` (milliseconds).
