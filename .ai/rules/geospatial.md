# Geospatial (PostGIS, GeoAlchemy, GeoPandas)

These rules extend the Python & FastAPI standards with geospatial-specific constraints.

## Database and SQLAlchemy

- Always consider query cardinality and indexes when adding spatial filters.
- Do not load large result sets into memory unnecessarily. Use pagination, bounding boxes, limits, or streaming.
- Avoid `SELECT *` in raw SQL. Be explicit about selected columns.
- Avoid committing inside low-level repository functions unless the project pattern explicitly does this.
- Transaction boundaries should usually live in the service layer or unit-of-work layer.

## GeoAlchemy and PostGIS

- Use GeoAlchemy types for geometry/geography columns.
- Always define SRID explicitly on geometry columns.
- Use the correct geometry type: `POINT`, `LINESTRING`, `POLYGON`, `MULTIPOLYGON`. Use `GEOMETRY` only when mixed types are genuinely required.
- Prefer `geometry` over `geography` unless distance/area calculations on spheroidal coordinates are required.
- Do not assume all geometries are valid. Use `ST_IsValid`, `ST_MakeValid`, or validation logic where needed.
- Do not compare geometries in different SRIDs.
- Do not silently transform geometries without documenting the source and target CRS.
- For performance, combine bounding-box prefilters with exact spatial predicates where helpful.
- Ensure spatial indexes exist for geometry columns used in spatial filters.
- Avoid applying `ST_Transform` to indexed columns inside high-volume WHERE clauses unless a matching functional index exists.
- Prefer transforming the query geometry to the table SRID before filtering.

## CRS rules

- Always know the CRS of every geometry. Use EPSG codes explicitly.
- Internal assessment and reference geometries in this project use EPSG:27700 unless a module explicitly documents another CRS.
- WKT/file inputs should default to EPSG:27700. Accept EPSG:4326 only when the API contract explicitly allows it, and transform immediately at the boundary before analysis.
- API GeoJSON output may use EPSG:4326 for client interoperability, but the output CRS decision must be explicit.
- For UK analysis, use EPSG:27700 where accurate area/distance calculations are required.
- For web maps and tiles, use EPSG:3857 where required.
- Do not calculate area, length, or distance in EPSG:4326 geometry coordinates. Transform to a projected CRS first.

## GeoPandas rules

- Use GeoPandas for batch geospatial processing, not for high-volume request-time database work unless the result size is controlled.
- Do not load entire large tables into GeoPandas inside API requests.
- Always check CRS before spatial operations. Always set CRS when constructing a `GeoDataFrame`.
- Use `to_crs()` only when the current CRS is correctly set.
- Use vectorised operations instead of row-by-row loops. Avoid `iterrows()` for geospatial processing unless the dataset is very small.
- Use spatial indexes and `sjoin` for spatial joins.
- Use Parquet/GeoParquet for intermediate geospatial data where practical. Avoid Shapefile unless required for interoperability.

## Geometry serialization

- Be explicit when converting between WKB, WKT, GeoJSON, Shapely geometry, GeoAlchemy geometry, and PostGIS geometry.
- Do not hand-roll GeoJSON where library support is available.
- Ensure API geometry responses are valid GeoJSON. Keep coordinate order consistent.
- For database output as GeoJSON, prefer `ST_AsGeoJSON` when appropriate. Explicitly choose and document the output SRID before serializing; for public/client GeoJSON this is often EPSG:4326.
- For Python-side serialization, use Shapely and Pydantic-compatible structures.
- Avoid returning huge GeoJSON payloads from APIs. Use limits, simplification, tiling, or pagination.

## Pydantic geometry schemas

- For geometry payloads, be explicit about the expected format: GeoJSON geometry, GeoJSON Feature, WKT, bounding box, tile coordinates, or lat/lon pair.
- Validate coordinate order clearly. For WGS84 coordinates, use longitude, latitude order.
- Validate bounding boxes: `minx < maxx`, `miny < maxy`, coordinates are within expected range, SRID is supported.

## Performance

- Limit every endpoint that returns features, and filter map endpoints by bounding box, tile or attribute.
- Filter in the database before loading results into Python, avoiding N+1 queries, with indexes for common filters.
- Run heavy spatial processing (large joins, file imports, tile generation, large GeoPandas workflows) outside request handlers, in a background job or batch command; an endpoint that starts a long-running one returns a job ID or status.

## Alembic migrations

- Every database schema change must include an Alembic migration. Migrations must be deterministic and reviewable.
- A Liquibase changeset must mirror its Alembic revision's behaviour, not just its end state. If the revision backfills before `SET NOT NULL` (or seeds, drops or rewrites rows), the changeset must do the same — `addColumn` nullable → `<sql>` backfill → `addNotNullConstraint`. The parity hook only checks a changeset exists, and the test suite never executes Liquibase.
- Review autogenerated migrations before committing. Ensure geometry columns, SRIDs, indexes, and constraints are correct.
- Include spatial indexes in migrations. Avoid destructive migrations unless explicitly required.
- For large tables, consider migration runtime and locking behaviour.

## Testing

### Database integration tests

- Use a real PostGIS database for spatial query tests. Do not rely on SQLite for PostGIS-specific behaviour.
- Test important spatial predicates against known geometries, SRID handling, and invalid geometry handling.

### Geospatial test fixtures

- Keep geometry fixtures small and readable. Prefer WKT or simple GeoJSON for test geometries.
- Always include CRS/SRID in fixtures. Store reusable fixtures in a shared test utility module.

### Mocking

- Use real PostGIS for spatial database behaviour. Avoid mocking SQLAlchemy query internals.
- Prefer repository integration tests for complex SQL/spatial queries.
- Mock external HTTP APIs and file/object storage only when the test is not about that behaviour.

## Security

- Validate and constrain user-provided table names, layer names, column names, CQL/filter expressions, file paths, CRS values, and bbox values.
- Do not allow arbitrary SQL from API input. Do not allow arbitrary file reads from user-provided paths.
- Enforce maximum request sizes for geometry uploads and maximum result sizes for feature APIs.
- Validate an uploaded file's type and size, stream or chunk large files rather than loading them whole, and clean up temporary files.
- Use GeoPackage, GeoParquet, or FlatGeobuf where appropriate. Avoid Shapefile for internal processing unless required.

## Logging

- Log SRID, layer, feature count and duration for spatial work; never whole geometries.

## Documentation and comments

Use docstrings for complex geospatial helpers and non-obvious CRS transformations. Document assumptions: CRS, geometry type, units, coordinate order, simplification tolerance, maximum expected dataset size.
