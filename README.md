# nrf-impact-assessor

This is work-in-progress. See [To Do List](./TODO.md)

- [nrf-impact-assessor](#nrf-impact-assessor)
  - [Requirements](#requirements)
    - [Python](#python)
    - [Environment Variable Configuration](#environment-variable-configuration)
    - [Linting and Formatting](#linting-and-formatting)
      - [Running Ruff](#running-ruff)
      - [Pre-commit Hooks](#pre-commit-hooks)
      - [VS Code Configuration](#vs-code-configuration)
      - [Ruff Configuration](#ruff-configuration)
    - [Docker](#docker)
  - [Makefile](#makefile)
  - [Local development](#local-development)
    - [Setup \& Configuration](#setup--configuration)
    - [Development](#development)
      - [Option 1: Startup script (preferred)](#option-1-startup-script-preferred)
      - [Option 2: Taskipy command](#option-2-taskipy-command)
      - [Docker Compose (manual)](#docker-compose-manual)
      - [Monitoring Stack (opt-in)](#monitoring-stack-opt-in)
    - [Testing](#testing)
  - [API endpoints](#api-endpoints)
  - [Custom Cloudwatch Metrics](#custom-cloudwatch-metrics)
  - [Pipelines](#pipelines)
    - [Dependabot](#dependabot)
    - [SonarCloud](#sonarcloud)
  - [Licence](#licence)
    - [About the licence](#about-the-licence)

## Requirements

### Python

Please install python `>= 3.14` and `pipx` in your environment. This template uses [uv](https://github.com/astral-sh/uv) to manage the environment and dependencies.

```python
# install uv via pipx
pipx install uv

# sync dependencies
uv sync

# install the OSTN15 grid, which coordinate conversions refuse to run without
uv run python -m nrf_impact_core.spatial.datum_grid

# source python venv
source .venv/bin/activate

# install the pre-commit hooks
pre-commit install
```

The assessments' shared code and the nutrient assessment are separate packages, `packages/nrf-impact-core` and `packages/nrf-nutrient`. `uv sync` installs both in editable mode, so import them as `nrf_impact_core` and `nrf_nutrient`. The rest of the service, including GCN, is in `app/`.

This opinionated template uses the [`Fast API`](https://fastapi.tiangolo.com/) Python API framework.

### Environment Variable Configuration

The application uses Pydantic's `BaseSettings` for configuration management in `app/config.py` (service), `packages/nrf-impact-core/src/nrf_impact_core/config.py`, `packages/nrf-nutrient/src/nrf_nutrient/config.py` and `app/gcn/config.py`, automatically mapping environment variables to configuration fields.

In CDP, environment variables and secrets need to be set using CDP conventions.  See links below:
- [CDP App Config](https://github.com/DEFRA/cdp-documentation/blob/main/how-to/config.md)
- [CDP Secrets](https://github.com/DEFRA/cdp-documentation/blob/main/how-to/secrets.md)

For local development - see [instructions below](#local-development).

### Linting and Formatting

This project uses [Ruff](https://github.com/astral-sh/ruff) for linting and formatting Python code.

#### Running Ruff

To run Ruff from the command line:

```bash
# Run linting with auto-fix
uv run ruff check . --fix

# Run formatting
uv run ruff format .
```

#### Package boundaries

`nrf_impact_core` is shared by every assessment, `nrf_nutrient` and `app.gcn` are
the assessments, and the rest of `app` is the service around them. Core imports
neither the assessments nor the service, the assessments import only core, and
they never import each other. [import-linter](https://import-linter.readthedocs.io/)
enforces this in CI with the contracts in `pyproject.toml`:

```bash
uv run lint-imports
```

A new top-level package under `app` fails the check until it is added to a layer
in the `app` contract.

#### Pre-commit Hooks

This project uses [pre-commit](https://pre-commit.com/) to run linting and formatting checks automatically before each commit.

The pre-commit configuration is defined in `.pre-commit-config.yaml`

To set up pre-commit hooks:

```bash
# Set up the git hooks
pre-commit install
```

To run the hooks manually on all files:

```bash
pre-commit run --all-files
```

#### VS Code Configuration

For the best development experience, configure VS Code to use Ruff:

1. Install the [Ruff extension](https://marketplace.visualstudio.com/items?itemName=charliermarsh.ruff) for VS Code
2. Configure your VS Code settings (`.vscode/settings.json`):

```json
{
    "editor.formatOnSave": true,
    "editor.codeActionsOnSave": {
        "source.fixAll.ruff": "explicit",
        "source.organizeImports.ruff": "explicit"
    },
    "ruff.lint.run": "onSave",
    "[python]": {
        "editor.defaultFormatter": "charliermarsh.ruff",
        "editor.formatOnSave": true,
        "editor.codeActionsOnSave": {
            "source.fixAll.ruff": "explicit",
            "source.organizeImports.ruff": "explicit"
        }
    }
}
```

This configuration will:

- Format your code with Ruff when you save a file
- Fix linting issues automatically when possible
- Organize imports according to isort rules

#### Ruff Configuration

Ruff is configured in the `.ruff.toml` file

### Docker

This repository uses Docker throughout its lifecycle i.e. both for local development and the environments. A benefit of this is that environment variables & secrets are managed consistently throughout the lifecycle.

See the `Dockerfile` and `compose.yml` for details.

## Makefile

A `Makefile` is provided for common development tasks. Run `make help` to see all available targets.

| Command | Description |
|:---|:---|
| `make help` | Show all available targets |
| `make test` | Run unit tests (`tests/`, `app/` and `packages/`) |
| `make lint` | Run Ruff linter |
| `make format` | Format code and auto-fix lint issues |
| `make build` | Build the service Docker container |
| `make up` | Start core services (detached) |
| `make down` | Stop core services |
| `make logs` | Tail service container logs |
| `make rebuild` | Rebuild and restart the service container |
| `make health` | Check the `/health` endpoint |
| `make monitoring-up` | Start all services including monitoring stack |
| `make monitoring-down` | Stop all services including monitoring stack |
| `make monitoring-logs` | Tail monitoring stack logs (TimescaleDB, Vector, Grafana) |

## Local development

### Setup & Configuration

Follow the convention below for environment variables and secrets in local development.

**Note** that it does not use `.env` or `python-dotenv` as this is not the convention in the CDP environment.

**Environment variables:** `compose/aws.env`.

**Secrets:** `compose/secrets.env`. You need to create this, as it's excluded from version control.

**Libraries:** Ensure the python virtual environment is configured and libraries are installed using `uv sync`, [as above](#python)

**Pre-Commit Hooks:** Ensure you install the pre-commit hooks, as above

See [docs/environment.md](./docs/environment.md) for a full reference of all environment variables.

### Development

There are two ways to run the app locally.

Both approaches inject `GIT_HASH` so the `/version` endpoint reports the current commit.

#### Option 1: Startup script (preferred)

The recommended way to run locally. This script checks Docker is running, starts dependent services, loads env files and secrets, then starts the app with hot-reload:

```bash
./scripts/start_dev_server.sh
```

The service will then run on `http://localhost:8085`.

#### Option 2: Taskipy command

Runs only the FastAPI application directly (no Docker, no dependent services). Use this when LocalStack and PostGIS are already running separately:

```bash
uv run task dev
```

#### Docker Compose (manual)

You can also manage Docker Compose services directly:

```bash
make up        # start core services (LocalStack, PostGIS)
make logs      # tail service logs
make rebuild   # rebuild and restart after code changes
```

Or directly:

```bash
docker compose --profile service up --build
```

#### Monitoring Stack (opt-in)

The monitoring services (TimescaleDB, Vector, Grafana) are defined in a separate `compose.monitoring.yml` and are not started by default. To include them:

```bash
make monitoring-up     # start core + monitoring services
make monitoring-logs   # tail TimescaleDB, Vector, Grafana logs
make monitoring-down   # stop everything
```

Once running, Grafana is available at `http://localhost:3000` (admin/admin).

### Testing

Ensure the python virtual environment is configured and libraries are installed using `uv sync`, [as above](#python)

Testing follows the [FastApi documented approach](https://fastapi.tiangolo.com/tutorial/testing/); using pytest & starlette.

```bash
make test      # or: uv run pytest tests/ app/ packages/ -v
```

## API endpoints

Every endpoint except `/health` and `/version` requires an `x-api-key` header
matching `IMPACT_ASSESSOR_API_KEY`.

| Endpoint | Description |
| :--- | :--- |
| `GET: /health` | Health check endpoint |
| `GET: /version` | Build info — reports the `GIT_HASH` the service was started with |
| `POST: /assess` | Submit a geometry file for assessment (202 Accepted; the job runs async) |
| `GET: /assess/{job_id}` | Poll the status and result of a submitted assessment job |
| `POST: /check-boundary` | Check whether an uploaded geometry intersects EDP areas |
| `POST: /compare-boundaries` | Report whether two boundaries cover substantially the same land |
| `POST: /boundary-lpas` | List the names of the LPAs a boundary overlaps |
| `GET: /tiles/{layer}/{z}/{x}/{y}.mvt` | Mapbox Vector Tile for a reference layer |
| `GET: /aerial_proxy/{z}/{x}/{y}` | Proxy a raster tile from the upstream aerial imagery source |
| `POST: /wwtw/nearby` | Find WWTW catchments within a given distance of an RLB polygon |
| `POST: /levy/recalculate` | Recalculate the levy for an EDP |
| `GET: /base-prices` | List every EDP with its full base price history |
| `POST: /base-prices` | Add a base price for an EDP |
| `PATCH: /base-prices/{base_price_id}` | Update a base price |
| `DELETE: /base-prices/{base_price_id}` | Delete a base price |
| `GET: /edps` | List every EDP, including the housing units each can commit to |
| `GET: /edps/{edp_id}` | Get an EDP, including the housing units it can commit to |
| `GET: /inflation-indexes` | List every inflation index, newest charging year first |
| `GET: /inflation-indexes/history` | List recorded inflation index additions, most recent first |
| `POST: /inflation-indexes` | Add the index for a charging year that has not begun yet |
| `PATCH: /inflation-indexes/{index_id}` | Update an inflation index |
| `DELETE: /inflation-indexes/{index_id}` | Delete an inflation index |

Conditional endpoints, mounted only when their feature flag is set:

| Endpoint | Enabled by | Description |
| :--- | :--- | :--- |
| `GET: /test/db` | `API_TESTING_ENABLED=true` | Check DB connectivity and row counts for all reference tables |
| `POST: /test/assess` | `API_TESTING_ENABLED=true` | Run an assessment synchronously from a WKT geometry — no S3 or polling |
| `POST: /test/enqueue` | `API_TESTING_ENABLED=true` | Enqueue an SQS job message with the geometry embedded in the body |
| `POST: /test/patch-backend` | `API_TESTING_ENABLED=true` | Fire a PATCH at nrf-backend via BackendClient (plumbing test) |
| `PUT: /test/edps/{edp_id}/capacity` | `API_TESTING_ENABLED=true` | Set the housing units an EDP can commit to, so journey tests on a shared environment can't run out |
| `POST: /admin/data-sync` | `DATA_SYNC_ENABLED=true` | Trigger a reference-data reload from S3 (see below) |
| `GET: /admin/data-sync/{run_id}` | `DATA_SYNC_ENABLED=true` | Poll the status of a data-sync run |
| `POST: /admin/data-sync/rollback` | `DATA_SYNC_ENABLED=true` | Roll back a completed data-sync run |

The `/admin/data-sync` endpoints authenticate with a separate `x-data-sync-token`
header matching `DATA_SYNC_AUTH_TOKEN`, not `x-api-key`.

## Reference data reload

Reference/spatial tables can be reloaded from S3 `pg_dump` files at runtime,
without a redeploy, via an authenticated background job. To copy your local
data to a CDP environment, follow
[Loading Local Data into RDS](docs/local-data-load.md#loading-local-data-into-rds),
which covers dumping, uploading and triggering through admin-frontend.
To load source files straight into a development RDS database (not CDP), follow
[Load Source Files into a Development RDS Database](docs/load-files-into-rds.md).

1. Publish the gzipped per-table dumps to S3 and write a manifest naming them.
   The manifest maps each table to its dump key (relative to
   `DATA_SYNC_S3_PREFIX`) plus the version to record. List only the tables you
   want to reload. A dump too large for one object may be given as the ordered
   list of its `split -b` part keys (as `make db-backup-tables` produces); list
   order is concatenation order and every part must be present.

   ```json
   {
     "tables": {
       "nn_catchments": {
         "key": "20260727/nn_catchments.sql.gz",
         "version": "20260727_090000"
       },
       "lookup_table": {
         "key": [
           "20260727/lookup_table.sql.gz.part-aa",
           "20260727/lookup_table.sql.gz.part-ab"
         ],
         "version": "20260727_090000"
       }
     }
   }
   ```

2. Enable and configure the endpoint via env vars:
   `DATA_SYNC_ENABLED=true`, `DATA_SYNC_S3_BUCKET`, `DATA_SYNC_S3_PREFIX`
   (optional), and `DATA_SYNC_AUTH_TOKEN`.

3. POST the manifest to trigger a reload, then poll for status (auth via the
   `X-Data-Sync-Token` header). A table already at the `version` in the manifest
   is skipped, unless you pass `?force=true`:

   ```bash
   # Trigger (202 Accepted, returns a run_id)
   curl -X POST "$BASE_URL/admin/data-sync?force=false" \
     -H "X-Data-Sync-Token: $TOKEN" \
     -H "Content-Type: application/json" \
     --data @manifest.json
   # or: make data-sync-trigger TOKEN=$TOKEN MANIFEST=manifest.json [FORCE=true]

   # Poll status
   curl "$BASE_URL/admin/data-sync/<run_id>" -H "X-Data-Sync-Token: $TOKEN"
   ```

Each run checks the dumps, then loads them as a new version of each table and
makes those versions active, all in one transaction: if any table fails, none of
them change. The previous version is kept, so `POST /admin/data-sync/rollback`
can go back one step. Runs are recorded in `data_sync_run` / `data_load_history`.
A partial unique index allows only one run in flight at a time (a concurrent
trigger returns `409`).

## Custom Cloudwatch Metrics

Uses the [aws embedded metrics library](https://github.com/awslabs/aws-embedded-metrics-python). An example can be found in `metrics.py`

In order to make this library work in the environments, the environment variable `AWS_EMF_ENVIRONMENT=local` is set in the app config. This tells the library to use the local cloudwatch agent that has been configured in CDP, and uses the environment variables set up in CDP `AWS_EMF_AGENT_ENDPOINT`, `AWS_EMF_LOG_GROUP_NAME`, `AWS_EMF_LOG_STREAM_NAME`, `AWS_EMF_NAMESPACE`, `AWS_EMF_SERVICE_NAME`

## Pipelines

### Dependabot

Dependabot is configured in [.github/dependabot.yml](.github/dependabot.yml) to check for updates weekly (Mondays, 08:30 London time) for:

- **Python** packages (`pip` / `pyproject.toml`) — direct dependencies only
- **Docker** base images (`Dockerfile`, `Dockerfile.vector`)

### SonarCloud

Instructions for setting up SonarCloud can be found in [sonar-project.properties](./sonar-project.properties)

## Licence

THIS INFORMATION IS LICENSED UNDER THE CONDITIONS OF THE OPEN GOVERNMENT LICENCE found at:

<http://www.nationalarchives.gov.uk/doc/open-government-licence/version/3>

The following attribution statement MUST be cited in your products and applications when using this information.

> Contains public sector information licensed under the Open Government license v3

### About the licence

The Open Government Licence (OGL) was developed by the Controller of Her Majesty's Stationery Office (HMSO) to enable
information providers in the public sector to license the use and re-use of their information under a common open
licence.

It is designed to encourage use and re-use of information freely and flexibly, with only a few conditions.
