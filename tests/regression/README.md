# Regression Tests

This directory contains end-to-end regression tests that validate the PostGIS implementation produces identical results to the legacy file-based system.

## Overview

Regression tests compare PostGIS-based assessment outputs against known-good baseline CSV files from the legacy script.

- **Database**: `nrf_impact` (production database)
- **Data**: Full reference dataset (~5.4M coefficient polygons)
- **Speed**: Slow (~3 minutes per test)
- **Mark**: `@pytest.mark.regression`

## Test Structure

```
tests/regression/
├── README.md              # This file
├── conftest.py            # Test fixtures (repository, tolerance)
└── test_regression.py     # End-to-end regression tests
```

## Running Regression Tests

```bash
# Run regression tests only
uv run pytest -m regression

# Run with verbose output
uv run pytest -m regression -v

# Run specific test
uv run pytest tests/regression/test_regression.py::test_postgis_single_site_assessment
```

## Prerequisites

### 1. Docker installed

### 2. IAT Input data
Download and extract `IAT Input.zip` to `iat_input/` directory (see main README for details)

### 3. One-Time Setup

The regression tests require the complete reference dataset to be loaded into PostgreSQL. This is a **one-time setup**.

```bash
# 1. Start PostgreSQL with PostGIS
docker compose up -d

# 2. Wait for PostgreSQL to be ready
docker compose logs postgres

# 3. Run database migrations
uv run alembic upgrade head

# 4. Load ALL reference data into PostGIS (takes ~5-10 minutes)
uv run python scripts/load_data.py

# 5. Verify data loaded correctly
psql postgresql://postgres:password@localhost:5432/nrf_impact -c "
    SELECT
        (SELECT COUNT(*) FROM nrf_reference.coefficient_layer) as coefficients,
        (SELECT COUNT(*) FROM nrf_reference.spatial_layer) as spatial_layers,
        (SELECT COUNT(*) FROM nrf_reference.lookup_table) as lookups;
"
```

**Expected output:**
```
 coefficients | spatial_layers | lookups
--------------+----------------+---------
      5459418 |          12172 |       2
```

## What's Tested

Regression tests validate:
- **End-to-end assessment pipeline** - From geometry input to final CSV output
- **Numerical accuracy** - Results match baseline within tolerance (0.01 kg/year absolute, 0.1% relative)
- **Column completeness** - All expected columns present
- **Edge cases** - Developments inside/outside catchments, missing data, etc.

Tests use real-world development geometries and compare against pre-generated baseline CSVs.

## Test Data

Located in `tests/data/`:

```
tests/data/
├── inputs/
│   ├── BnW_small_under_1_hectare/           # Shapefile format
│   │   └── BnW_small_under_1_hectare.shp
│   └── BnW_small_under_1_hectare_geojson/   # GeoJSON format
│       └── BnW_small_under_1_hectare.geojson
│
└── expected/
    └── BnW_small_under_1_hectare.csv        # Known-good baseline
```

**Baseline files are the source of truth** - generated once from the legacy script and committed to git.

## Comparison with Integration Tests

| Aspect | Integration Tests | Regression Tests |
|--------|------------------|------------------|
| **Location** | `tests/integration/` | `tests/regression/` |
| **Mark** | `@pytest.mark.integration` | `@pytest.mark.regression` |
| **Database** | `test_nrf_impact` (test DB) | `nrf_impact` (production DB) |
| **Data** | Small fixtures (~10 rows) | Full dataset (~5.4M polygons) |
| **Setup** | Automatic (fixtures) | Manual (`load_data.py`) |
| **Speed** | Fast (<5s) | Slow (~3 min) |
| **Purpose** | Test Repository layer | Test end-to-end results |
| **Run** | `uv run pytest -m integration` | `uv run pytest -m regression` |

## Fixture data and full data

The regression tests run against two kinds of data, and markers say which one a test needs:

| Marker | Data | What it checks | Where it runs |
|--------|------|----------------|---------------|
| `fixture_data` | `tests/data/fixtures/`, loaded by `scripts/load_data.py --fixtures-dir` | Every output frame and column matches the golden files in `tests/data/expected/golden/` | CI, on every PR that touches assessment code, models, schema or test data |
| `full_data` | The full reference dataset | Results match the legacy-script baselines for the full Broads & Wensum set | Manually, against a database holding the full data, before the final merge of each stage of the assessment packages split |
| neither | Either | Single-site nutrient and both GCN routes match the legacy baselines | Both |

```bash
# What CI runs (fixture data)
uv run pytest -m "regression and not full_data" --override-ini="addopts="

# Against a database holding the full reference data
uv run pytest -m "regression and not fixture_data" --override-ini="addopts="
```

Check which data a database holds before relying on a result: the fixtures load one `coefficient_layer` row, the full data about 5.4M.

### Recapturing the golden files

The golden files only hold for the fixture data loaded the way CI loads it. Recapture them only when a change in results is intended, and say so in the PR. The steps are in the docstring of `scripts/capture_golden_outputs.py`.

## Troubleshooting

### Database connection fails
```bash
# Check PostgreSQL is running
docker compose ps

# Test connection
psql postgresql://postgres:password@localhost:5432/nrf_impact -c "SELECT version();"
```

### Data not loaded
```bash
# Check if data exists
psql postgresql://postgres:password@localhost:5432/nrf_impact -c "
    SELECT COUNT(*) FROM nrf_reference.coefficient_layer;
"

# Re-run data loading if needed
uv run python scripts/load_data.py
```

### Tests are slow
This is expected. The coefficient layer has 5.4M polygons. Each test:
- Loads full dataset into memory
- Performs spatial intersections
- Calculates nutrient impacts

### Tests are skipped
Regression tests are deselected by default. You must explicitly run them:

```bash
# This skips regression tests
uv run pytest

# This runs them
uv run pytest -m regression
```

### Numerical differences
Small differences (<0.01 kg/year) are expected due to:
- Floating-point arithmetic
- Different calculation order
- Rounding differences

If differences are larger, investigate the calculation logic.

## Adding New Regression Tests

1. Generate baseline CSV from legacy script
2. Add baseline to `tests/data/expected/`
3. Add input geometry to `tests/data/inputs/`
4. Add test case to `test_regression.py`
5. Commit baseline and inputs to git

Example:
```python
@pytest.mark.regression
@pytest.mark.parametrize(
    "geometry_file",
    ["new_test_site/new_test_site.shp"],
    ids=["new_test"],
)
def test_postgis_new_site(
    production_repository: Repository,
    test_data_dir: Path,
    tolerance: dict[str, float],
    tmp_path: Path,
    geometry_file: str,
):
    # Test implementation...
```
