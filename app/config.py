"""Service settings: API server, database, AWS, backend, tiles, data sync and
aerial proxy.

Assessment settings live with their package: app/core/config.py,
app/nutrient/config.py and app/gcn/config.py.
"""

import os

from pydantic import Field, HttpUrl, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class AppConfig(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")
    python_env: str | None = None
    host: str = "127.0.0.1"
    port: int = 8086
    log_config: str | None = None
    mongo_uri: str | None = None
    mongo_database: str = "nrf-impact-assessor"
    mongo_truststore: str = "TRUSTSTORE_CDP_ROOT_CA"
    aws_endpoint_url: str | None = None
    http_proxy: HttpUrl | None = None
    enable_metrics: bool = False
    tracing_header: str = "x-cdp-request-id"
    workers: int = 1
    impact_assessor_api_key: str = Field(
        default="",
        description=(
            "Required value of the x-api-key header on incoming requests to "
            "non-public endpoints (reads IMPACT_ASSESSOR_API_KEY)"
        ),
    )

    @model_validator(mode="after")
    def _require_api_key_in_production(self) -> AppConfig:
        # Fail closed at startup if the api key is unset in production. Allows
        # empty values in dev/test so local stacks without auth wired still boot.
        if self.python_env == "production" and not self.impact_assessor_api_key:
            msg = "IMPACT_ASSESSOR_API_KEY is required in production"
            raise ValueError(msg)
        return self


config = AppConfig()


LOCAL_DB_HOSTS = frozenset({"localhost", "127.0.0.1", "::1"})

# Token lifetime is 15 minutes; recycle connections at 10 minutes
# to ensure fresh tokens before expiry. Lives here so DatabaseSettings can
# validate the keepalive interval against it without importing the engine.
IAM_TOKEN_POOL_RECYCLE_SECONDS = 600


class DatabaseSettings(BaseSettings):
    """Database connection configuration for PostGIS."""

    model_config = SettingsConfigDict(
        env_prefix="DB_",
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    host: str = Field(default="localhost", description="Database host")
    port: int = Field(default=5432, description="Database port")
    database: str = Field(default="nrf_impact", description="Database name")
    user: str = Field(default="postgres", description="Database user")

    iam_authentication: bool = Field(
        default=True,
        description="Use IAM authentication for RDS (set to false for local dev)",
    )
    local_password: str = Field(
        default="",
        description="Static password for local development",
    )

    ssl_mode: str = Field(
        default="require",
        description="SSL mode for database connections (require, verify-ca, verify-full)",
    )
    rds_truststore: str = Field(
        default="RDS_ROOT_CA",
        description="Name of TRUSTSTORE_* env var containing RDS CA cert",
    )
    keepalive_warm_slots: int = Field(
        default=3,
        ge=1,
        description=(
            "Maximum idle pool slots the keepalive refreshes per tick. Bounds "
            "the per-replica connection floor when the service scales out."
        ),
    )
    keepalive_interval_seconds: int = Field(
        default=240,
        ge=0,
        description=(
            "How often the background keepalive refreshes pooled connections; "
            "must stay below the pool recycle window. Set to 0 to disable."
        ),
    )

    @model_validator(mode="after")
    def _keepalive_must_tick_inside_recycle_window(self) -> DatabaseSettings:
        # Ticking at or past pool_recycle lets connections age out between
        # refreshes, so the keepalive logs that it started while a request
        # still pays the reconnect. Fail at startup instead. 0 disables it.
        if self.keepalive_interval_seconds >= IAM_TOKEN_POOL_RECYCLE_SECONDS:
            msg = (
                f"DB_KEEPALIVE_INTERVAL_SECONDS must be below the "
                f"{IAM_TOKEN_POOL_RECYCLE_SECONDS}s pool recycle window "
                f"(got {self.keepalive_interval_seconds}), or 0 to disable"
            )
            raise ValueError(msg)
        return self

    @model_validator(mode="after")
    def _disable_iam_for_local_hosts(self) -> DatabaseSettings:
        """Default IAM auth off for a local database.

        IAM tokens are only ever issued for RDS, so a loopback host means local
        development, where the Makefile/compose would otherwise have to supply
        DB_IAM_AUTHENTICATION=false. Scripts run directly (no make, no compose)
        would try to mint a token for localhost and fail on missing AWS
        credentials. An explicit DB_IAM_AUTHENTICATION still wins.
        """
        if (
            "iam_authentication" not in self.model_fields_set
            and self.host in LOCAL_DB_HOSTS
        ):
            self.iam_authentication = False
        return self

    @property
    def connection_url(self) -> str:
        # quote, not quote_plus: URL parsers decode %20 back to a space but
        # leave a "+" literal, so a password containing a space would arrive
        # with a "+" in place of it.
        from urllib.parse import quote

        if self.local_password:
            password = quote(self.local_password, safe="")
            return f"postgresql+psycopg2://{self.user}:{password}@{self.host}:{self.port}/{self.database}"
        return f"postgresql+psycopg2://{self.user}@{self.host}:{self.port}/{self.database}"  # NOSONAR - intentional: trust auth for local dev without a password


class BackendConfig(BaseSettings):
    """Configuration for nrf-backend callback."""

    model_config = SettingsConfigDict(
        env_prefix="BACKEND_",
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    base_url: str = Field(default="", description="Base URL for nrf-backend API")
    api_key: str = Field(
        default="",
        description=(
            "Value of the x-api-key header sent on outbound calls to nrf-backend "
            "(reads BACKEND_API_KEY)"
        ),
    )
    callback_timeout: int = Field(
        default=30, ge=1, description="HTTP timeout in seconds for callbacks"
    )

    @model_validator(mode="after")
    def _require_api_key_in_production(self) -> BackendConfig:
        # Fail closed at startup if the api key is unset in production. Allows
        # empty values in dev/test so local stacks without auth wired still boot.
        if os.environ.get("PYTHON_ENV") == "production" and not self.api_key:
            msg = "BACKEND_API_KEY is required in production"
            raise ValueError(msg)
        return self

    callback_max_retries: int = Field(
        default=3, ge=0, description="Max retry attempts for failed callbacks"
    )


class AWSConfig(BaseSettings):
    """AWS resource configuration for ECS worker deployment."""

    model_config = SettingsConfigDict(
        env_prefix="AWS_",
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    account_id: str = ""
    region: str = Field(default="eu-west-2")
    sqs_queue_url: str = ""
    endpoint_url: str | None = Field(
        default=None, description="Override AWS endpoint for LocalStack"
    )


class ApiServerConfig(BaseSettings):
    """Configuration for the HTTP API server."""

    model_config = SettingsConfigDict(
        env_prefix="API_",
        env_file=".env",
        case_sensitive=False,
        extra="ignore",
    )

    host: str = Field(
        default="0.0.0.0",  # noqa: S104
        description="Host interface to bind the API server",
    )
    port: int = Field(
        default=8085, ge=1, le=65535, description="Port for the API server"
    )
    tracing_header: str = Field(
        default="x-cdp-request-id",
        description="HTTP header name for CDP distributed tracing",
    )
    testing_enabled: bool = Field(
        default=False,
        description="Enable /test endpoints for development (default: false)",
    )
    assess_job_ttl_seconds: int = Field(
        default=3600,
        ge=60,
        description="Time-to-live for /assess job results before cleanup (seconds)",
    )
    max_upload_bytes: int = Field(
        default=2 * 1024 * 1024,
        ge=1,
        description="Maximum file upload size in bytes (default: 2 MB)",
    )


class TileServerConfig(BaseSettings):
    """Configuration for the XYZ vector tile endpoint."""

    model_config = SettingsConfigDict(
        env_prefix="TILE_",
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    cache_max_size: int = Field(default=1000)
    cache_ttl_seconds: int = Field(default=3600)
    version_ttl_seconds: int = Field(default=300)
    min_zoom: int = Field(default=0)
    max_zoom: int = Field(default=22)


class DataSyncConfig(BaseSettings):
    """Configuration for S3-triggered reference-data reload."""

    model_config = SettingsConfigDict(
        env_prefix="DATA_SYNC_",
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    enabled: bool = Field(
        default=False, description="Mount the /admin/data-sync endpoint"
    )
    s3_bucket: str = Field(default="", description="Bucket holding dump objects")
    s3_prefix: str = Field(default="", description="Key prefix for dump objects")
    auth_token: str = Field(
        default="", description="Shared token required to trigger a reload"
    )
    lock_key: int = Field(
        default=728191, description="Postgres advisory lock key for reload runs"
    )
    tables: list[str] = Field(
        default_factory=lambda: [
            "coefficient_layer",
            "edp_boundary_layer",
            "edp_edges",
            "edp_excluded_areas",
            "gcn_ponds",
            "gcn_risk_zones",
            "lookup_table",
            "lpa_boundaries",
            "nn_catchments",
            "subcatchments",
            "wwtw_catchments",
        ],
        description="Fallback allow-list; manifest 'tables' map is authoritative",
    )


# First zoom served by the WMS rather than the WMTS pyramid, which is a fixed
# grid and caches better. Raising this trades close-in detail for cheaper tiles.
AERIAL_WMS_MIN_ZOOM = 14


class AerialProxyConfig(BaseSettings):
    """Configuration for the aerial tile proxy endpoint."""

    model_config = SettingsConfigDict(
        env_prefix="AERIAL_PROXY_",
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    base_url: str = Field(
        default="",
        description=(
            "Upstream WMTS GetTile URL without the tile coordinates, e.g. "
            "https://tiles.example.com/APGB.wmtsx?SERVICE=WMTS&REQUEST=GetTile"
            "&VERSION=1.0.0&LAYER=APGB_Latest_UK_250mm&STYLE=Default"
            "&FORMAT=image%2Fpng&TILEMATRIXSET=GoogleMapsExtended. "
            "TILEMATRIX/TILEROW/TILECOL are set per request"
        ),
    )
    wms_base_url: str = Field(
        default="",
        description=(
            "Optional WMS GetMap URL without CRS/BBOX/WIDTH/HEIGHT, serving tiles "
            "from AERIAL_WMS_MIN_ZOOM up, e.g. https://tiles.example.com/Apgb.wmsx"
            "?SERVICE=WMS&VERSION=1.3.0&REQUEST=GetMap&LAYERS=APGB_Latest_UK_125mm"
            "&STYLES=&FORMAT=image%2Fjpeg. Imagery is requested in EPSG:27700 and "
            "reprojected to Web Mercator with OSTN15; any CRS given is replaced. "
            "Left empty, the WMTS serves every zoom"
        ),
    )
    timeout_seconds: int = Field(
        default=10, ge=1, description="HTTP timeout for upstream tile requests"
    )
    max_tile_bytes: int = Field(
        default=2 * 1024 * 1024,
        ge=1,
        description=(
            "Maximum accepted size of an upstream tile response body; a 256px "
            "raster tile is well under this, so anything larger is misbehaviour"
        ),
    )
    cache_max_size: int = Field(
        default=500, ge=1, description="Max number of cached upstream tiles"
    )
    cache_max_bytes: int = Field(
        default=128 * 1024 * 1024,
        ge=1,
        description=(
            "Total payload budget for the tile cache; caps resident memory per "
            "worker, which cache_max_size alone cannot"
        ),
    )
    cache_ttl_seconds: int = Field(
        default=3600, ge=1, description="Cache entry TTL in seconds"
    )
    missing_cache_ttl_seconds: int = Field(
        default=300,
        ge=1,
        description=(
            "How long a 'no imagery here' result is cached, so panning over "
            "uncovered regions does not re-hit the upstream for every tile"
        ),
    )
    error_cache_ttl_seconds: int = Field(
        default=15,
        ge=1,
        description=(
            "How long an upstream failure is cached; kept short so the proxy "
            "recovers quickly once the upstream is healthy again"
        ),
    )
