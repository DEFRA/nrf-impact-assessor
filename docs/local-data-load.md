# Local Data Load

This guide explains how to load spatial reference data into a local PostGIS database for development and integration testing, and how to [copy that data from local to RDS](#loading-local-data-into-rds) in a CDP environment.

> **WARNING — Destructive operation.** The script **deletes all existing data** for each layer being loaded before inserting new data. It will prompt for confirmation before proceeding. Always ensure you have a backup or can re-source the data files before running.

---

## Overview

`scripts/load_data.py` reads spatial files and lookup databases from a local directory and writes them into the `public` schema in PostgreSQL/PostGIS. It is the only supported mechanism for seeding a local database with reference data. It can also load the same files into RDS: see [Load Source Files into RDS](load-files-into-rds.md).

The script handles three categories of data:

| Category | DB Table | Source Format |
|---|---|---|
| Spatial layers (catchments, boundaries, GCN, EDP) | One table per layer — see [Spatial layer tables](#spatial-layer-tables) | Shapefile / GeoDatabase / GeoPackage |
| Coefficient polygons | `public.coefficient_layer` | GeoPackage (GPKG) |
| Lookup tables | `public.lookup_table` | SQLite |

---

## Prerequisites

Before running the script, ensure the following are in place:

1. **PostGIS database is running** — the `db` service must be up:
   ```bash
   docker compose up postgres
   ```

2. **Database migrations have been applied** — run Alembic to create the schema:
   ```bash
   uv run alembic upgrade head
   ```

3. **uv is installed** — the project uses `uv` as its package manager. See the README if not already set up.

4. **Source data files are available** — the reference data files are not stored in this repository. Obtain them from the shared data store and place them under a local directory (e.g. `./iat_input`). See [Source Data Files](#source-data-files) below for the full list.

5. **`scripts/.env.local` is configured** — copy the example and set your paths:
   ```bash
   cp scripts/.env.example scripts/.env.local
   # Then edit scripts/.env.local
   ```

If you only need the small committed test data, skip steps 4 and 5 and use [`make load-fixtures`](#load-the-committed-fixtures).

---

## Configuration

All file paths are read from `scripts/.env.local`. This file is gitignored and must be created locally.

### `.env.local` reference

| Variable | Description | Example value |
|---|---|---|
| `BASE_PATH` | Root directory containing all source data files | `./iat_input` |
| `COEFFICIENT_GPKG` | Coefficient layer GeoPackage (relative to `BASE_PATH`) | `nutrients/NMSCoefficientLayer_England_v2_IAT.gpkg` |
| `COEFFICIENT_LAYER` | Layer name inside the GeoPackage | `NMSCoefficientLayer_England_v2_IAT` |
| `WWTW_SHAPEFILE` | WwTW catchments file (relative to `BASE_PATH`) | `nutrients/wwtw files/WwTW_all_features.gpkg` |
| `LPA_SHAPEFILE` | LPA boundaries file (relative to `BASE_PATH`) | `nutrients/LPA/LPA_National.gpkg` |
| `NN_CATCHMENT_SHAPEFILE` | NN catchments file (relative to `BASE_PATH`) | `nutrients/Catchments/NN_Catchments_03_2024.gpkg` |
| `SUBCATCHMENT_SHAPEFILE` | WFD subcatchments shapefile (relative to `BASE_PATH`) | `nutrients/Catchments/WFD_Surface_Water_Operational_Catchments_Cycle_2.shp` |
| `LOOKUP_DATABASE` | SQLite database with WwTW and rates lookups (relative to `BASE_PATH`) | `nutrients/SQL_Lookups/Interim_coeffs.sqlite` |
| `EDP_BOUNDARY_GPKG` | EDP boundary GeoPackage (relative to `BASE_PATH`) | `nutrients/EDP/edp_boundary_extents.gpkg` |
| `EDP_BOUNDARY_LAYER` | Layer name inside the EDP GeoPackage | `edp_boundary_extents` |
| `EDP_EXCLUDED_AREAS_GPKG` | EDP excluded areas GeoPackage (relative to `BASE_PATH`) | `nutrients/EDP/edp_excluded_areas.gpkg` |
| `EDP_EXCLUDED_AREAS_LAYER` | Layer name inside the excluded areas GeoPackage | `edp_excluded_areas` |
| `GCN_RISK_ZONES_GDB` | GCN Risk Zones GeoPackage or GeoDatabase (relative to `BASE_PATH`) | `gcn/GCN_RZ_NRF_Final.gpkg` |
| `GCN_RISK_ZONES_LAYER` | Layer name inside the GCN Risk Zones file | `GCN_RZ_NRF_Final` |
| `GCN_PONDS_GDB` | GCN Ponds GeoPackage or GeoDatabase (relative to `BASE_PATH`) | `gcn/NRF_Ponds.gpkg` |
| `GCN_PONDS_LAYER` | Layer name for ponds inside the file | `NRF_Ponds` |
| `EDP_EDGES_GDB` | EDP Edges GeoDatabase (relative to `BASE_PATH`) | `gcn/IIAT_Layers.gdb` |
| `EDP_EDGES_LAYER` | Layer name for EDP edges inside the GDB | `EDP_Edge` |
| `TEST_SHAPEFILE` | Default test shapefile used by `test_wkt.py` | `tests/data/inputs/nutrients/BnW_small_under_1_hectare/BnW_small_under_1_hectare.shp` |
| `OUTPUT_DIR` | Output directory for script results | `./output` |

The example values match `scripts/.env.example`. The loader reads shapefiles, GeoPackages and GeoDatabases, so point each variable at the format you were given.

The database connection comes from the `DB_*` variables (`DB_HOST`, `DB_PORT`, `DB_DATABASE`, `DB_USER`, `DB_LOCAL_PASSWORD` — see [environment.md](environment.md)). Set them in the shell, in `scripts/.env.local` or in a repo-root `.env`, in that order of precedence. The defaults suit the compose database.

---

## Usage

All commands below are available as `make` targets or as direct `uv run` invocations.

### Load all data

```bash
make load-data
# equivalent:
uv run python scripts/load_data.py
```

Loads all spatial layers, the coefficient layer, EDP boundaries, and all lookup tables. You will be prompted to confirm before any data is deleted.

### Load specific layers

```bash
make load-data-layer LAYER=nn_catchments
# equivalent:
uv run python scripts/load_data.py --layer nn_catchments

# multiple layers (direct invocation only):
uv run python scripts/load_data.py --layer wwtw_catchments --layer lpa_boundaries
```

Valid `--layer` / `LAYER` values:

| Value | Description | DB Table |
|---|---|---|
| `wwtw_catchments` | Wastewater treatment works catchment polygons | `wwtw_catchments` |
| `lpa_boundaries` | Local planning authority boundary polygons | `lpa_boundaries` |
| `nn_catchments` | Nutrient neutrality catchment polygons | `nn_catchments` |
| `subcatchments` | WFD surface water operational catchments | `subcatchments` |
| `gcn_risk_zones` | Great crested newt habitat risk zones | `gcn_risk_zones` |
| `gcn_ponds` | GCN pond locations | `gcn_ponds` |
| `edp_edges` | EDP edge geometries | `edp_edges` |
| `coefficients` | Nutrient mitigation coefficient polygons (~31.4M features) | `coefficient_layer` |
| `edp_boundary_layer` | EDP boundary extent polygon | `edp_boundary_layer` |
| `edp_excluded_areas` | Buffered SSSI areas excluded from EDP mitigation | `edp_excluded_areas` |

Each layer loads into its own table in the `public` schema. The legacy shared
`spatial_layer` table has been dropped (revision `c3d7e1f2a4b6`).

### Load specific lookup tables

```bash
make load-data-lookup LOOKUP=wwtw_lookup
# equivalent:
uv run python scripts/load_data.py --lookup wwtw_lookup
```

Valid `--lookup` / `LOOKUP` values:

| Value | Description | Source SQLite table |
|---|---|---|
| `wwtw_lookup` | WwTW permits, concentrations and subcatchment assignments | `WwTw_lookup` |
| `rates_lookup` | Nutrient generation rates by NN catchment | `rates_lookup` |

> **Note:** Selective lookup loading is not yet fully implemented. Specifying `--lookup` currently loads all lookup tables regardless of the value given.

### Load sample data only

```bash
make load-data-sample
# equivalent:
uv run python scripts/load_data.py --sample
```

Loads at most 100 features per layer. Use this for quick smoke tests where full coverage is not required. The `--sample` flag can be combined with `--layer`.

### Load the committed fixtures

```bash
make load-fixtures
# equivalent:
uv run python scripts/load_data.py --fixtures-dir tests/data/fixtures/
```

Loads the small fixture files in this repository. It needs no `scripts/.env.local` and **does not ask for confirmation**. The meta-repo's Tilt stack runs the same load, so a database started with `tilt up` holds fixture data until you load the full set.

### Other options

| Option | Effect |
|---|---|
| `--batch-size N` | Features read and written at a time (default 100,000). Lower it if memory is tight; `0` reads each layer in one go |
| `--yes`, `-y` | Skip the confirmation prompt |

Passing only `--layer` leaves the lookup tables alone, and passing only `--lookup` leaves the layers alone.

---

## Source Data Files

The table below lists every source file consumed by the script and what it maps to in the database.

| Source file (relative to `BASE_PATH`) | Layer / table | Format |
|---|---|---|
| `nutrients/NMSCoefficientLayer_England_v2_IAT.gpkg` | `coefficient_layer` | GeoPackage |
| `nutrients/wwtw files/WwTW_all_features.gpkg` | `wwtw_catchments` | GeoPackage |
| `nutrients/LPA/LPA_National.gpkg` | `lpa_boundaries` | GeoPackage |
| `nutrients/Catchments/NN_Catchments_03_2024.gpkg` | `nn_catchments` | GeoPackage |
| `nutrients/Catchments/WFD_Surface_Water_Operational_Catchments_Cycle_2.shp` | `subcatchments` | Shapefile |
| `nutrients/EDP/edp_boundary_extents.gpkg` | `edp_boundary_layer` | GeoPackage |
| `nutrients/EDP/edp_excluded_areas.gpkg` | `edp_excluded_areas` | GeoPackage |
| `nutrients/SQL_Lookups/Interim_coeffs.sqlite` | `lookup_table` | SQLite |
| `gcn/GCN_RZ_NRF_Final.gpkg` | `gcn_risk_zones` | GeoPackage |
| `gcn/NRF_Ponds.gpkg` | `gcn_ponds` | GeoPackage |
| `gcn/IIAT_Layers.gdb` | `edp_edges` | GeoDatabase |

If a source file is missing the script prints a warning and **skips that layer** rather than aborting. This allows partial loads when only a subset of files is available.

---

## What the Script Does

For each spatial layer and the coefficient layer, the script:

1. **Copies** a shapefile or GeoPackage to a temporary directory, so GDAL never modifies the original. Allow free disk space for the largest file.
2. **Counts** the features to load (at most 100 with `--sample`).
3. **Deletes** the existing rows for the layer.
4. **Reads and inserts** the file in batches. For each batch it:
   - assumes `EPSG:27700` (British National Grid) if there is no CRS, and reprojects any other CRS
   - converts 3D geometries to 2D
   - rejects the layer if any geometry is invalid or missing
   - assigns a new UUID (`id`) and version `1` to every row
   - stores all non-geometry attributes in the JSONB `attributes` column or, for the coefficient layer, renames the source columns to snake_case and turns non-numeric coefficients into `NULL`
5. **Checks** that the number of rows written matches the source, then commits and prints the row count.

Steps 3 to 5 share one transaction per layer. If a layer fails, its existing rows are kept, the script stops, and the layers loaded before it stay loaded.

Lookup tables are different. The script normalises legacy column names (e.g. `NN_Catchment` → `nn_catchment`), replaces `NaN`/`Inf` with `NULL`, then deletes and inserts in separate transactions. A lookup failure prints `Error loading <table>` but **does not stop the script or change its exit code**, so read the output.

---

## Database Schema

All tables live in the `public` PostgreSQL schema.

### Spatial layer tables

Each spatial layer has its own table. There is no shared table and no
`layer_type` discriminator column — the table you query *is* the layer.

| Table | Holds |
|---|---|
| `wwtw_catchments` | Wastewater treatment works catchment polygons |
| `lpa_boundaries` | Local planning authority boundaries |
| `nn_catchments` | Nutrient neutrality catchment boundaries |
| `subcatchments` | WFD surface water operational catchments |
| `gcn_risk_zones` | Great crested newt habitat risk zones |
| `gcn_ponds` | GCN pond locations |
| `edp_edges` | EDP edge geometries |
| `edp_boundary_layer` | EDP boundary extent polygon |
| `edp_excluded_areas` | Buffered SSSI areas excluded from EDP mitigation |

All nine share an identical column set:

| Column | Type | Description |
|---|---|---|
| `id` | `UUID` | Primary key (generated by script) |
| `version` | `INTEGER` | Data version, indexed (always `1` for script-loaded data) |
| `geometry` | `GEOMETRY (EPSG:27700)` | Geometry with a GiST spatial index. Declared as generic `GEOMETRY`, so a layer may hold a mix of `POLYGON` and `MULTIPOLYGON` |
| `name` | `VARCHAR` | Feature name if present in source, indexed |
| `attributes` | `JSONB` | All original attributes from source file |
| `created_at` | `TIMESTAMPTZ` | Row creation time |

> The legacy `public.spatial_layer` table, superseded by these per-layer tables,
> is dropped by revision `c3d7e1f2a4b6`. Databases predating the squashed
> baseline kept it around empty; upgrading to head clears it.

### `public.coefficient_layer`

Dedicated table for the nutrient mitigation coefficient polygons (~31.4M rows).

| Column | Type | Description |
|---|---|---|
| `id` | `UUID` | Primary key |
| `version` | `INTEGER` | Data version |
| `geometry` | `MULTIPOLYGON (EPSG:27700)` | Geometry with spatial index |
| `crome_id` | `VARCHAR` | CROME land use identifier |
| `lu_curr_n_coeff` | `FLOAT` | Current land use nitrogen coefficient |
| `lu_curr_p_coeff` | `FLOAT` | Current land use phosphorus coefficient |
| `n_resi_coeff` | `FLOAT` | Residential nitrogen coefficient |
| `p_resi_coeff` | `FLOAT` | Residential phosphorus coefficient |
| `created_at` | `TIMESTAMPTZ` | Row creation time |

### `public.lookup_table`

JSONB-based lookup tables.

| Column | Type | Description |
|---|---|---|
| `id` | `UUID` | Primary key |
| `name` | `VARCHAR` | Lookup identifier (e.g. `wwtw_lookup`) |
| `version` | `INTEGER` | Data version |
| `data` | `JSONB` | Array of row objects from source SQLite table |
| `schema` | `JSONB` | Optional schema descriptor for the rows in `data` |
| `description` | `VARCHAR` | Human-readable description |
| `source` | `VARCHAR` | Provenance of the lookup data |
| `license` | `VARCHAR` | Licence attached to the source data |
| `created_at` | `TIMESTAMPTZ` | Row creation time |

---

## Backup & Restore

> **Take a backup before running any load command.** The load script is destructive — it deletes existing rows for each layer before inserting new data.

All backup targets write compressed `.sql.gz` files to `./backups/` by default. The output directory can be overridden with `BACKUP_DIR=<path>`.

The targets expect this repository's own postgres container, `nrf-postgis`. With the meta-repo stack (`tilt up`), name its container instead:

```bash
export DB_CONTAINER=nrf-solution-postgres-1
```

### Running against a postgres outside Docker

The backup and restore targets shell into the compose postgres container
(`DB_CONTAINER`, default `nrf-postgis`). Clear that variable to run the same
`pg_dump`/`psql` commands directly against a postgres installed on the host:

```bash
make db-backup DB_CONTAINER=
make db-restore DB_CONTAINER= BACKUP_FILE=./backups/foo.sql.gz
export DB_CONTAINER=          # or set it once for the whole shell
```

Native mode adds `-h $DB_HOST -p $DB_PORT` (container mode must not pass those:
inside the container the client uses the local socket, and `DB_PORT` is the
*published* host port). It needs the postgres client tools on `PATH` — prefer a
`pg_dump` matching the server's major version, because a newer `pg_dump` emits
syntax (`\restrict`, `transaction_timeout`) that an older `psql` cannot replay.
Every target passes `--no-password`, so a server that wants a password needs
`PGPASSWORD` exported or a `~/.pgpass` entry rather than an interactive prompt.
`DB_NAME` and `DB_USER` are overridable the same way.

### Per-table backup (recommended before a load)

Produces a schema file (DDL + grants) and one data-only `.sql.gz` file per table
listed in the Makefile's `DB_TABLES`, all timestamped together so they can be
restored as a set. Files larger than `BACKUP_PART_SIZE` (default 100 MB, to stay
under GitHub's limit) are split into `.part-*` pieces; `SPLIT=0` turns splitting off.
It also writes `restore_commands.txt`, a set of `psql` commands for a remote
database. Read [Fallback: psql as the DDL user](#fallback-psql-as-the-ddl-user)
before using it.

```bash
make db-backup-tables
# output:
#   backups/public_schema_20260316_120000.sql.gz            ← schema DDL + grants
#   backups/public_coefficient_layer_20260316_120000.sql.gz
#   backups/public_edp_boundary_layer_20260316_120000.sql.gz
#   backups/public_lookup_table_20260316_120000.sql.gz
#   backups/public_wwtw_catchments_20260316_120000.sql.gz
#   ...one per DB_TABLES entry
```

`DB_TABLES` is the single list driving both `db-backup-tables` and
`db-restore-tables`, so a new reference table must be added there to be included
in either. On restore, a table with no matching backup file logs a warning and
is skipped rather than failing the run.

`DB_TABLES` also carries `levy_inflation_index`, which is not a data-sync table.
No table references it, so `restore_commands.txt` truncates it like the others
(`DB_FK_REFERENCED_TABLES` lists any table that needs `DELETE FROM` instead).
`edps` and `base_prices` are not in the list: a migration seeds them and admins
manage them.

`load_data.py` loads no levy data. `edps`, `base_prices` and
`levy_inflation_index` are seeded by migration only, and admins add later rows.

### Full database backup

The entire `nrf_impact` database (schema + data + custom types + grants), split into `.sql.gz.part-*` files of up to 100 MB. Set `SPLIT=0` for a single `.sql.gz`.

```bash
make db-backup

# Custom output directory:
make db-backup BACKUP_DIR=~/my-backups
```

### Schema-only backup

DDL only — tables, enums, indexes, and grants. No row data.

```bash
make db-backup-schema
```

### Cluster-level roles and grants

Captures PostgreSQL roles and server-level grants that `pg_dump` does not include.

```bash
make db-backup-globals
```

### Restore

**Per-table restore** — use `db-restore-tables` (not `db-restore`). It applies the schema file first (ensuring the `public` schema, custom types, and grants exist) and then restores each table's data:

```bash
make db-restore-tables BACKUP_DIR=./backups
```

It picks the most recent `public_schema_*.sql.gz` and `public_<table>_*.sql.gz` files found in `BACKUP_DIR`. All files in the dir can coexist from multiple backup runs — the latest per name is used.

**Full database restore** — for backups produced by `db-backup`:

```bash
make db-restore BACKUP_FILE=./backups/nrf_impact_20260316_120000.sql.gz
```

For a split backup, give the name without the `.part-*` suffix.

> **Restore into an empty database.** Neither target clears existing rows first,
> and neither stops on SQL errors, so restoring over populated tables prints
> duplicate-key errors, leaves the old rows in place and still ends with
> "restore complete". Check the result with `make db-tables`.

Both targets pipe the decompressed SQL through `psql` into the running container. Run `docker compose up postgres` first if the container is not already up.

### Backup file naming

| Target | File pattern |
|---|---|
| `db-backup-tables` | `backups/public_schema_<YYYYMMDD_HHMMSS>.sql.gz` (schema + grants) |
| `db-backup-tables` | `backups/public_<table>_<YYYYMMDD_HHMMSS>.sql.gz` (data, one per table; `.part-*` added when split) |
| `db-backup-tables` | `backups/restore_commands.txt` (overwritten on each run) |
| `db-backup` | `backups/nrf_impact_<YYYYMMDD_HHMMSS>.sql.gz.part-*` (no suffix with `SPLIT=0`) |
| `db-backup-schema` | `backups/nrf_impact_schema_<YYYYMMDD_HHMMSS>.sql.gz` |
| `db-backup-globals` | `backups/nrf_impact_globals_<YYYYMMDD_HHMMSS>.sql.gz` |

Files from a single `make` invocation carry the same timestamp, give or take a second, which identifies backups taken together.

---

## Loading Local Data into RDS

Use this to copy reference data from your local database to the RDS database of a CDP environment. There are two ways to do it:

| | Data-sync (recommended) | [`load_data.py`](load-files-into-rds.md) |
|---|---|---|
| Loads from | Dumps of your local tables | The source files (GeoPackage, shapefile, GeoDatabase, SQLite) |
| Needs a direct connection to RDS | No | Yes |
| Quality checks and load history | Yes | No (geometry validity only) |
| Can be rolled back | Yes, one version | No |

The rest of this section covers data-sync: you upload table dumps to S3, and the deployed impact-assessor loads them into RDS itself.

```mermaid
flowchart LR
    A["Local PostGIS"] -->|"make db-backup-tables"| B["Dump files"]
    B -->|"admin-frontend uploads API"| C["S3 bucket"]
    C -->|"POST /api/data-sync"| D["impact-assessor in CDP"]
    D -->|"checks, then loads"| E["RDS"]
```

Try it in a lower environment first.

### Before you start

You need:

- the data loaded and checked locally
- the target environment's admin-frontend URL, and its API token (`UPLOAD_API_BEARER_TOKEN`)
- the impact-assessor in that environment running with `DATA_SYNC_ENABLED=true`, reading the bucket that admin-frontend uploads to (see [environment.md](environment.md))
- the impact-assessor's `DATA_SYNC_S3_PREFIX` for that environment
- the environment's Liquibase migrations up to date with your local schema
- `curl` and `jq`

### 1. Check the local data

```bash
make db-tables
```

Confirm the row counts are those of the full data set. A database started by Tilt holds only fixtures, and one loaded with `--sample` holds 100 rows per layer. The reload rejects a table with fewer than 90% of the rows currently live, but **nothing catches this when the RDS table is empty**.

Each table must also hold a single `version`, because a dump includes every version and the reload merges them into one. `load_data.py` always leaves one. If you have run data-sync locally, reload the table first.

### 2. Dump the tables

```bash
make db-backup-tables BACKUP_DIR=./backups/rds BACKUP_PART_SIZE=95m
```

Use an empty `BACKUP_DIR`. The 95 MB part size matters: uploads are limited to 100 MB including the request overhead, so a part of the default size is rejected.

You only need the `public_<table>_*` files for the tables you are changing. Do not upload `public_schema_*` (Liquibase manages the RDS schema) or `public_levy_inflation_index_*` (not a data-sync table, and a manifest naming it fails).

### 3. Upload the dumps

Uploads go through admin-frontend to CDP Uploader, which virus-scans each file and writes it to S3. Set the connection details without leaving the token in your shell history:

```bash
export ADMIN_URL="https://<admin-frontend-host>"
read -rs UPLOAD_TOKEN && export UPLOAD_TOKEN
```

Then upload one table at a time. Save this as a script outside the repository, or paste it into `bash`:

```bash
TABLE=nn_catchments
set -o pipefail
auth="Authorization: Bearer $UPLOAD_TOKEN"

for f in ./backups/rds/public_${TABLE}_*.sql.gz*; do
  started=$(curl -sSf -X POST "$ADMIN_URL/api/uploads/initiate" \
    -H "$auth" -H "Content-Type: application/json" \
    -d '{"redirect":"/done"}') || break
  id=$(jq -r .uploadId <<<"$started")
  url=$(jq -r .uploadUrl <<<"$started")

  curl -sSf -o /dev/null -X POST "$ADMIN_URL$url" -H "$auth" -F "file=@$f" || break

  # Wait for the virus scan
  while true; do
    details=$(curl -sSf "$ADMIN_URL/api/uploads/$id" -H "$auth") || break 2
    [ "$(jq -r .uploadStatus <<<"$details")" = "ready" ] && break
    sleep 3
  done

  echo "$(basename "$f")  $(jq -r '.form.file.s3Key // "REJECTED"' <<<"$details")"
done
```

It prints each file name with its S3 key, in part order. Keep this output for the manifest. If it stops early or prints `REJECTED`, fix the cause and upload that table again.

The same requests are in admin-frontend's `bruno/` collection. If you have AWS credentials that can write to the bucket, `aws s3 cp` works too.

### 4. Write the manifest

Create `manifest.json` outside the repository, with one entry per table:

```json
{
  "tables": {
    "nn_catchments": {
      "key": "<key>",
      "version": "20261230_090000"
    },
    "coefficient_layer": {
      "key": ["<key of part-aa>", "<key of part-ab>", "<key of part-ac>"],
      "version": "20261230_090000"
    }
  }
}
```

- **`key`** is relative to `DATA_SYNC_S3_PREFIX`. The upload prints the full key, so remove the prefix from the front.
- **Split dumps** list every part, in order. Uploaded files get generated names, so the service cannot detect a missing or misplaced part from the keys.
- **`version`** is a label for this load. A table already at that version is skipped, so use a new one each time.
- **Related tables** belong in the same manifest. `lookup_table` is checked against `nn_catchments`, `wwtw_catchments` and `subcatchments`.

### 5. Start the reload and follow it

```bash
curl -sS -X POST "$ADMIN_URL/api/data-sync" \
  -H "Authorization: Bearer $UPLOAD_TOKEN" \
  -H "Content-Type: application/json" \
  --data @manifest.json
# {"runId":"…","status":"running"}

curl -sS "$ADMIN_URL/api/data-sync/<runId>" -H "Authorization: Bearer $UPLOAD_TOKEN"
```

Repeat the second command until `status` is `success` or `failed`. A failed run gives the reason in `error`.

All the tables load in one transaction. The service keeps using the old data until the end, and if any table fails, none of them change.

### 6. Check the result

On success the impact-assessor logs `Post-sync table status`, with the row count and version of each table. Counts include the previous version kept for rollback, so a table can show about twice its size. Then run a known assessment in that environment.

### Undo a reload

```bash
curl -sS -X POST "$ADMIN_URL/api/data-sync/rollback" \
  -H "Authorization: Bearer $UPLOAD_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"tables":["nn_catchments"]}'
```

This returns the named tables to their previous version. Only one previous version is kept, so you can go back one step, and a table's first ever load cannot be undone.

### Fallback: psql as the DDL user

Use this only when data-sync is unavailable. You need a host that can reach RDS, and credentials for `nrf_impact_assessor_ddl`, which owns the tables. It skips the quality checks and load history, deletes the version kept for rollback, and blocks reads of the table while it runs. Take an RDS snapshot first.

**Do not run `restore_commands.txt` as it stands against RDS:**

- its first line replays the schema, which fails because the tables already exist
- its `levy_inflation_index` line deletes the rows admins have added
- it does not reset `data_active_version`, so the service can see no data afterwards

Load each table like this instead, with `PGHOST`, `PGUSER`, `PGPASSWORD`, `PGDATABASE` and `PGSSLMODE=require` set:

```bash
TABLE=nn_catchments
# Check the dump is present and complete before truncating anything
(set -o pipefail; cat ./backups/rds/public_${TABLE}_*.sql.gz* | gunzip -t) && {
  echo "BEGIN; TRUNCATE TABLE public.$TABLE;"
  cat ./backups/rds/public_${TABLE}_*.sql.gz* | gunzip -c
  echo "DELETE FROM public.data_active_version WHERE table_name = '$TABLE';"
  echo "COMMIT;"
} | psql -v ON_ERROR_STOP=1
```

Removing the `data_active_version` row makes reads fall back to the highest version in the table, which is the one just loaded. Restart the impact-assessor afterwards to clear its caches. The next data-sync of that table should use `?force=true`, because the load history no longer describes what is there.

---

## Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| `ValidationError` on startup | `scripts/.env.local` is missing or incomplete | Copy `.env.example` to `.env.local` and fill in all required variables |
| `File not found` warning, layer skipped | Source file path is wrong in `.env.local` | Check `BASE_PATH` and the relative paths match your local directory layout |
| `Missing expected columns` error | Coefficient GeoPackage has unexpected column names | Verify the `COEFFICIENT_LAYER` variable matches the layer name in the GPKG and that source column names match those documented above |
| `Connection refused` / DB error | PostGIS is not running | Run `docker compose up postgres` and re-run the script |
| `relation "public.nn_catchments" does not exist` | Migrations have not been applied | Run `uv run alembic upgrade head` |
| Load completes but row count is 0 | Source file is empty or CRS mismatch caused all geometries to be dropped | Open the source file in QGIS to verify it contains data; check CRS |
| Coefficient load is very slow | The layer has ~31.4M polygons | This is normal; use `--sample` for quick tests |
| Load is killed or runs out of memory | Batches are too large for the machine | Lower `--batch-size`, e.g. `--batch-size 25000` |
| `invalid or missing geometries` error | The source file has broken geometries | Repair them in the source file (e.g. QGIS *Fix geometries*) and reload; the existing rows were kept |
| `db-backup-tables` produces empty files | Container not running or DB name wrong | Confirm `docker compose up postgres` is running and `nrf-postgis` is the container name (for the meta-repo stack use `DB_CONTAINER=nrf-solution-postgres-1`, or clear it to use a host postgres) |
| `zcat: can't stat` on restore | Wrong path passed to `BACKUP_FILE` | Use the full or relative path, e.g. `make db-restore BACKUP_FILE=./backups/foo.sql.gz` |
| GRANT errors after per-table restore | Used `db-restore` instead of `db-restore-tables` | Use `make db-restore-tables BACKUP_DIR=./backups` — it applies schema grants before data |
| `no public_schema_*.sql.gz found` | Backup was taken before the schema file was added | Re-take the backup with the current `db-backup-tables`, or manually restore globals + schema first |
| Service finds no data after `load_data.py` on RDS | `data_active_version` points at a version that was deleted | [Reset the active version](load-files-into-rds.md#4-check-which-version-the-service-reads) |
| RDS upload returns `413` | The part is over the 100 MB limit | Dump again with `BACKUP_PART_SIZE=95m` |
| RDS reload returns `409` | Another reload is running | Wait for it to finish |
| RDS reload fails with `do not repeat the prefix in the key` | A manifest key is wrong or includes `DATA_SYNC_S3_PREFIX` | Correct the key, removing the prefix |
| RDS reload fails with `rule=row_count` | The dump is empty or has under 90% of the live rows | Check you dumped the full data set, not fixtures or a sample |
| RDS reload succeeds but nothing changes | The table was already at that `version` | Use a new `version`, or add `?force=true` |

---

## Related Documentation

- [load-files-into-rds.md](load-files-into-rds.md) — Loading source files straight into RDS
- [environment.md](environment.md) — Application, database and data-sync environment variables
- [nrf-admin-frontend API](https://github.com/DEFRA/nrf-admin-frontend/blob/main/docs/api.md) — The upload and data-sync routes
- [local-testing.md](local-testing.md) — Running assessments locally after data is loaded
