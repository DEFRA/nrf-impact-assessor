# Load Source Files into a Development RDS Database

This guide explains how to load reference data files (GeoPackage, shapefile, GeoDatabase, SQLite) into a **development RDS database** with `scripts/load_data.py`, the same script that loads a local database.

> **Not for CDP environments.** To load data into a CDP environment, use [data-sync](local-data-load.md#loading-local-data-into-rds), which checks the data and can be rolled back.

You don't need a database dump, an S3 upload or data-sync.

> **WARNING:** this permanently deletes the existing rows of each table you load, including any older version kept for rollback. If anyone else uses the database, check with them and take an RDS snapshot first.

## Before you start

You need a machine that can connect to RDS, with:

- this repository, with dependencies installed (`uv sync`)
- the source data files
- `psql`
- the development RDS host name, and the name and login (password or IAM) of a database user that can write to the tables. This is normally the user that ran the migrations

The database migrations must already have run, so that the tables exist.

## 1. Point the script at your files

```bash
cp scripts/.env.example scripts/.env.local
```

Skip the copy if you already have `scripts/.env.local`. Edit the file so that `BASE_PATH` is the folder holding your data, and the other paths match your files. Every variable must stay in the file, even for data you aren't loading. The [configuration table](local-data-load.md#configuration) describes each one.

## 2. Connect to RDS

Run every command from here on in one `bash` terminal, from the repository root. Don't put these settings in `scripts/.env.local`, or a later local load will go to RDS.

```bash
export DB_HOST="<development-rds-host>"
export DB_PORT=5432
export DB_DATABASE=nrf_impact
export DB_USER="<database-user>"
export PGSSLMODE=require
```

Then use **one** of these:

**Password**

```bash
export DB_IAM_AUTHENTICATION=false
read -rs DB_LOCAL_PASSWORD    # type or paste the password, then press Enter
export DB_LOCAL_PASSWORD
export PGPASSWORD="$DB_LOCAL_PASSWORD"
```

**IAM** (needs the AWS CLI and credentials for the account that holds the database; `DB_HOST` must be the real RDS host, not a `localhost` tunnel)

```bash
export DB_IAM_AUTHENTICATION=true
export AWS_REGION=eu-west-2
export PGPASSWORD="$(aws rds generate-db-auth-token --hostname "$DB_HOST" \
  --port "$DB_PORT" --username "$DB_USER" --region "$AWS_REGION")"
```

The IAM password for `psql` lasts 15 minutes. If `psql` later refuses to log in, run the last command again.

Define a shortcut for `psql`, and check that you are connected to the right database:

```bash
rds() { psql -h "$DB_HOST" -p "$DB_PORT" -U "$DB_USER" -d "$DB_DATABASE" "$@"; }

echo "$DB_HOST"
rds -c "SELECT current_database(), current_user"
```

## 3. Load the data

Name only the data you want to replace. **With no options, the script replaces everything.**

```bash
# One or more layers
uv run python scripts/load_data.py --layer nn_catchments --layer wwtw_catchments

# The coefficient layer (about 31 million rows, so allow plenty of time)
uv run python scripts/load_data.py --layer coefficients

# The lookups (this loads both wwtw_lookup and rates_lookup)
uv run python scripts/load_data.py --lookup wwtw_lookup
```

| To replace this table | Use |
|---|---|
| `coefficient_layer` | `--layer coefficients` |
| `edp_boundary_layer` | `--layer edp_boundary_layer` |
| `edp_edges` | `--layer edp_edges` |
| `edp_excluded_areas` | `--layer edp_excluded_areas` |
| `gcn_ponds` | `--layer gcn_ponds` |
| `gcn_risk_zones` | `--layer gcn_risk_zones` |
| `lookup_table` | `--lookup wwtw_lookup` |
| `lpa_boundaries` | `--layer lpa_boundaries` |
| `nn_catchments` | `--layer nn_catchments` |
| `subcatchments` | `--layer subcatchments` |
| `wwtw_catchments` | `--layer wwtw_catchments` |

The script asks `Do you want to continue?`. Type `y` to go ahead.

Don't use `--sample`, `--fixtures-dir` or `make load-fixtures` here. They replace the real data with a small test set.

Read the output before moving on:

- `Successfully loaded … records` means the layer loaded.
- `Inserted lookup …` means the lookup loaded.
- `Skipping …: File not found` means **nothing was loaded** for that layer. Correct the path in `scripts/.env.local` and run it again.
- `Error …` means the load failed. A failed layer keeps its old rows, but a failed lookup may have been deleted, so fix the cause and run it again.

## 4. Check which version the service reads

The script saves rows as version `1`. If data-sync has been used on this database before, the service may be set to read a different version, and would find no data.

```bash
rds -c "SELECT table_name, active_version FROM public.data_active_version WHERE active_version <> 1"
```

If none of the tables you loaded are listed, go to step 5.

If any are listed, set them to version `1`, naming **only** the tables you loaded:

```bash
rds -c "UPDATE public.data_active_version SET active_version = 1, updated_at = now()
        WHERE table_name IN ('nn_catchments', 'wwtw_catchments')"
```

## 5. Check the result

1. Compare each table's row count with its source file:

   ```bash
   rds -c "SELECT count(*) FROM public.nn_catchments"
   ```

   `lookup_table` holds one row per lookup, so expect 2.

2. Restart any impact-assessor that uses this database, so that it stops using cached data.
3. Run an assessment whose result you know.
4. Close the terminal, so that later commands can't reach RDS by mistake.

## Troubleshooting

| Problem | What to do |
|---|---|
| `ValidationError` when the script starts | A variable is missing from `scripts/.env.local`. Compare it with `scripts/.env.example` |
| Connection timed out or refused | This machine can't reach RDS. Check `DB_HOST` and your network access |
| Password or IAM authentication failed | Repeat the login commands in step 2, and check `DB_IAM_AUTHENTICATION` matches the login you are using |
| `No TRUSTSTORE_RDS_ROOT_CA cert found` warning | You can ignore this. The connection is still encrypted |
| `permission denied for table …` | Your database user can't write to that table. Repeat step 2 as the user that owns the tables |
| `invalid or missing geometries` | Repair the source file (for example, QGIS *Fix geometries*) and load it again |
| The load runs out of memory | Add `--batch-size 25000` |
| The service finds no data after the load | Repeat step 4, then restart the impact-assessor |

If you later run data-sync on a table you loaded this way, use `?force=true`, because its load history won't include this load.
