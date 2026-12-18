---
description: Python and FastAPI development standards for this project
globs: ["**/*.py"]
alwaysApply: true
---

# Python & FastAPI Standards

## Code Style

- Write concise, technically precise Python with accurate type hints on all function signatures.
- Target Python 3.14 and use modern standard-library typing syntax.
- Prefer functional, declarative patterns; avoid classes unless they provide clear value.
- Favour modularisation and iteration over duplication.
- Do not redefine a constant another `app/` module or `app/config.py` already holds (e.g. a square-metres-per-hectare factor); import it.
- Name variables descriptively using auxiliary verbs: `is_active`, `has_permission`, `should_retry`.
- Use lowercase with underscores for all new Python file and directory names.
- Apply the RORO pattern (Receive an Object, Return an Object) for non-trivial function boundaries.
- Never mention a Jira ticket number (e.g. `NRF2-1234`) in a comment or docstring — it is harder to follow than the information itself and goes out of date. The commit and PR already carry the ticket link; put the rationale inline in the comment instead, concisely.
- Follow `.ruff.toml` for formatting, import ordering, lint rules, and ignored rules.

## Functions and Async

- Use `def` for pure synchronous functions and for sync database/geospatial repository code.
- Use `async def` for FastAPI handlers only when they await request/body parsing, async clients, or background orchestration.
- Do not block the event loop from `async def`; offload CPU-bound, geospatial, sync SQLAlchemy, or other blocking work with `asyncio.to_thread()` or move it behind a worker.
- Prefer Pydantic models over raw `dict` for API input validation and response schemas.
- Keep route handlers thin — delegate logic to service or utility functions.
- Keep GeoDataFrame, CRS, PostGIS, and assessment business logic outside route handlers where practical.

## Module Layout

Organise new modules in the repo's existing style. For FastAPI router modules, prefer this order:

1. Imports
2. Logger and `APIRouter`
3. Configuration/constants
4. Pydantic request/response models
5. Repository or dependency helpers
6. Supporting utilities
7. Route handlers

## Error Handling

- Handle errors and edge cases at the top of functions — validate early, return early.
- Use guard clauses rather than deeply nested conditionals.
- Avoid `else` after a `return`; let the happy path fall through naturally.
- Raise `HTTPException` for expected, client-facing errors with meaningful detail messages.
- Handle unexpected errors in middleware — not inside route handlers.
- Log errors with enough context to diagnose without exposing internals to the caller.
- Avoid returning raw exception text from public endpoints unless the route is explicitly test/debug-only.

## FastAPI Conventions

- Define routes with explicit return type annotations.
- Use FastAPI's dependency injection for shared state, DB sessions, and auth.
- Prefer `lifespan` context managers over deprecated `@app.on_event("startup/shutdown")`.
- Apply middleware for cross-cutting concerns: logging, error monitoring, request tracing.
- Use `Pydantic BaseModel` consistently for request bodies and response schemas.
- Use `Annotated[..., Query/Form/Body]` for endpoint parameter metadata.
- Set `response_model` on public endpoints and use `response_model_by_alias=True` when API responses require aliases.
- Keep test-only endpoints behind existing test configuration gates.

## Database & SQL Safety

The repository layer mixes the SQLAlchemy ORM/query builder with raw `text()` for PostGIS work, so SQL injection is a live risk. Follow these rules when writing or reviewing DB code:

- Pass **values** as bound parameters, never interpolate them into the SQL. With `text()` use named placeholders and a params dict: `session.execute(text("... WHERE name = :name"), {"name": name})`. Never f-string, `.format()`, `%`, or `+` a value into a SQL string.
- Geometry/WKT from request input must go through bound params (`ST_GeomFromText(:geom_wkt)`) or a GeoAlchemy2 expression inside a `select()` — never string-interpolated.
- SQL **identifiers** (schema, table, column names) cannot be parameterised. Only interpolate an identifier when both are true: (1) it comes from a hard-coded allowlist (e.g. the `TILE_LAYERS` dict) or a validated ORM construct, never request input; and (2) it is checked with a strict allowlist regex (see `_assert_safe_identifier` / `_assert_safe_qualified` in `app/repositories/repository.py`) before it reaches the SQL string.
- When `text()` SQL is built from compiled ORM expressions (e.g. `_sa_params`), the structural args (`overlay_table`, `overlay_filter`, `output_field`) must be developer-controlled ORM constructs, not request-derived — the regex allowlists are the last line of defence, not a licence to pass user input.
- A `# noqa: S608` (Ruff's SQL-injection lint) is only acceptable alongside a comment proving the interpolated value is from an allowlist/constant. When reviewing, treat any `S608` suppression, f-string/`.format()`/`%`/`+` in a `text()` call, or identifier interpolation as a finding until you have traced the value to a non-request, validated source.

## Performance

- Never block the event loop from async request handlers.
- This project currently uses sync SQLAlchemy/PostGIS and geospatial libraries; do not convert to async DB access unless the architecture and driver stack are changed intentionally.
- Cache static or frequently read data (Redis or in-memory) where latency matters.
- Use lazy loading for large datasets; avoid pulling unnecessary columns or rows.
- Optimise serialisation — let Pydantic handle validation rather than manual dict manipulation.
- Do not expand module-level mutable state for durable production workflows. In-memory state is only acceptable when bounded, tested, and safe across restarts/workers.

## Dependencies

- **FastAPI** — web framework
- **Pydantic v2** — validation and serialisation
- **Pydantic Settings** — environment-backed configuration
- **SQLAlchemy 2.0** — sync ORM/database access in the current architecture
- **psycopg2** — PostgreSQL driver
- **GeoPandas / GeoAlchemy2** — geospatial processing and PostGIS integration
- **uv** — dependency and task execution
- **Ruff** — formatting and linting
- **pytest** — test runner

## Pydantic v2

- Use `model_config` for Pydantic model configuration.
- Use `Field(...)` for aliases, validation constraints, examples, and descriptions.
- Use `model_dump()` / `model_validate()` instead of Pydantic v1 APIs.
- Preserve external camelCase aliases where backend/API contracts require them.

## Testing

- Add or update focused pytest coverage for API behaviour, validation, error paths, and geospatial edge cases.
- Prefer existing test fixtures and helper patterns under `tests/`.
- Do not define a helper, fixture or constant that another test file already has (e.g. `_gdf`, a BNG `crs` dict, a WGS84 transformer, a test `box(...)`, LPA or EDP names). On the second copy, move it to the nearest `conftest.py` or a shared module such as `tests/unit/boundary_fixtures.py` and switch every copy in the same change. Grep `tests/` for each new helper name and literal before adding it.
- A copy need not be identical. A fixture with the same role but other coordinates (a polygon with a hole, a geometry declaring an unsupported CRS), the same value written another way (a WKT string for a `box(...)`), or an insert helper that differs only in its table or a column value all count: share one, parametrised where needed.
- When 3+ tests differ only in data, write one `@pytest.mark.parametrize` test. To cover a new table or case, add a parameter to the existing parametrised test rather than copying its body.
- Run the smallest relevant test set first, then broader tests when shared behaviour changes.
- A test that a database constraint rejects a row must match that constraint's name in the error (e.g. `pytest.raises(IntegrityError, match="ck_base_prices_base_price")`), not just the error type. A table with several constraints otherwise lets a different violation (a foreign key, a NOT NULL) pass the test.
- Put exactly one call inside a `pytest.raises` block: the call under test. SonarQube flags a block that also builds the call's arguments inline (`calculate_levy(_charge("1"), 1, date(2028, 6, 24), [...])`), because a helper that raises the same error would pass the test. Build fixtures, dates and lists into local variables before the `with`, then pass the names in.
- Keep assertions on the exception after the `with` block, using `as exc` (`assert exc.value.amount == ...`). An assertion inside the block after the raising call never runs.

## Key Priorities

1. Correctness first — edge cases and errors handled explicitly.
2. Readability — code should be self-documenting through naming, not comments.
3. Performance — keep async request paths responsive and offload blocking work deliberately.
4. Maintainability — small, focused functions; clear dependency boundaries.
