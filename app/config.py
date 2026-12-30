import os
import tempfile
from dataclasses import dataclass
from pathlib import Path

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


# ---------------------------------------------------------------------------
# Physical constants (immutable)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class PhysicalConstants:
    """Constants shared across the app: physical, mathematical and geometric."""

    CRS_BRITISH_NATIONAL_GRID: str = "EPSG:27700"
    DAYS_PER_YEAR: float = 365.25
    SQUARE_METRES_PER_HECTARE: float = 10_000.0
    MILLIGRAMS_PER_KILOGRAM: float = 1_000_000.0
    # Smallest area a boundary must share with an exclusion zone or an LPA to
    # count as overlapping it. It only absorbs arithmetic noise: a shared edge can
    # come back from an intersection or a reprojection as a sliver measured in
    # square millimetres.
    # At 0.001 m² (10 cm², a 1 mm depth across 1 m of edge) any real contact
    # clears it, including hand-drawn slips into an exclusion zone, which run
    # 0.005-0.008 m². Raising it would forgive those: a policy decision, not a
    # numerical one.
    MIN_OVERLAP_SQM: float = 0.001


CONSTANTS = PhysicalConstants()


# ---------------------------------------------------------------------------
# Assessment configuration
# ---------------------------------------------------------------------------


class GreenspaceConfig(BaseSettings):
    """Configuration for greenspace adjustment in large developments."""

    model_config = SettingsConfigDict(
        env_prefix="GS_",
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    threshold_area_ha: float = Field(
        default=2.5,
        description="Development area (ha) above which greenspace is assumed",
    )
    greenspace_percent: float = Field(
        default=10.0, description="Percentage of development assumed as greenspace"
    )
    nitrogen_coeff: float = Field(
        default=3.0, description="Greenspace nitrogen coefficient (kg/ha/year)"
    )
    phosphorus_coeff: float = Field(
        default=0.2, description="Greenspace phosphorus coefficient (kg/ha/year)"
    )


class SuDsConfig(BaseSettings):
    """Configuration for Sustainable Drainage Systems (SuDS) mitigation."""

    model_config = SettingsConfigDict(
        env_prefix="SUDS_",
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    threshold_area_ha: float = Field(
        default=2.5,
        description="Development area (ha) at or above which SuDS is applied",
    )
    capture_percent: float = Field(
        default=100.0, description="Share of runoff entering SuDS (%)"
    )
    removal_rate_percent: float = Field(
        default=15.0, description="SuDS nutrient removal rate (%)"
    )

    @property
    def total_reduction_factor(self) -> float:
        return (self.capture_percent / 100) * (self.removal_rate_percent / 100)


class AssessmentConfig(BaseSettings):
    """Main configuration for nutrient impact assessment business rules."""

    model_config = SettingsConfigDict(
        env_prefix="IAT_",
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    precautionary_buffer_percent: float = Field(
        default=20.0,
        description="Precautionary buffer added to total nutrient impacts (%)",
    )
    greenspace: GreenspaceConfig = Field(
        default_factory=GreenspaceConfig,
        description="Greenspace adjustment configuration",
    )
    suds: SuDsConfig = Field(
        default_factory=SuDsConfig, description="SuDS mitigation configuration"
    )
    fallback_wwtw_id: int = Field(
        default=141, description="WwTW ID for developments outside modeled catchments"
    )
    occupancy_rate: float = Field(
        default=2.11, description="EDP-wide occupancy rate (people per dwelling)"
    )
    water_usage_L_per_person_day: float = Field(  # noqa: N815
        default=110.0, description="EDP-wide water usage (litres per person per day)"
    )

    @property
    def precautionary_buffer_factor(self) -> float:
        return self.precautionary_buffer_percent / 100


class RequiredColumns:
    """Required column names in input Red Line Boundary shapefile (normalized snake_case)."""

    ID = "id"
    NAME = "name"
    DWELLING_CATEGORY = "dwelling_category"
    SOURCE = "source"
    DWELLINGS = "dwellings"
    SHAPE_AREA = "shape_area"
    GEOMETRY = "geometry"

    @classmethod
    def all(cls) -> list[str]:
        return [
            cls.ID,
            cls.NAME,
            cls.DWELLING_CATEGORY,
            cls.SOURCE,
            cls.DWELLINGS,
            cls.SHAPE_AREA,
            cls.GEOMETRY,
        ]


class OutputColumns:
    """Column names in final output CSV."""

    RLB_ID = "RLB_ID"
    ID = "id"
    NAME = "Name"
    DWELLING_CATEGORY = "Dwel_Cat"
    SOURCE = "Source"
    DWELLINGS = "Dwellings"
    DEV_AREA_HA = "Dev_Area_Ha"
    AREA_IN_NN_CATCHMENT = "AreaInNNCatchment"
    NN_CATCHMENT = "NN_Catchment"
    DEV_SUBCATCHMENT = "Dev_SubCatchment"
    MAJORITY_LPA = "Majority_LPA"
    MAJORITY_WWTW_ID = "Majority_WwTw_ID"
    WWTW_NAME = "WwTW_name"
    WWTW_SUBCATCHMENT = "WwTw_SubCatchment"
    N_LU_UPLIFT = "N_LU_Uplift"
    P_LU_UPLIFT = "P_LU_Uplift"
    N_LU_POST_SUDS = "N_LU_postSuDS"
    P_LU_POST_SUDS = "P_LU_postSuDS"
    OCC_RATE = "Occ_Rate"
    WATER_USAGE_L_DAY = "Water_Usage_L_Day"
    LITRES_USED = "Litres_used"
    NITROGEN_2025_2030 = "Nitrogen_2025_2030"
    NITROGEN_2030_ONWARDS = "Nitrogen_2030_onwards"
    PHOSPHORUS_2025_2030 = "Phosphorus_2025_2030"
    PHOSPHORUS_2030_ONWARDS = "Phosphorus_2030_onwards"
    N_WWTW_TEMP = "N_WwTW_Temp"
    P_WWTW_TEMP = "P_WwTW_Temp"
    N_WWTW_PERM = "N_WwTW_Perm"
    P_WWTW_PERM = "P_WwTW_Perm"
    N_TOTAL = "N_Total"
    P_TOTAL = "P_Total"

    @classmethod
    def final_output_order(cls) -> list[str]:
        return [
            cls.RLB_ID,
            cls.ID,
            cls.NAME,
            cls.DWELLING_CATEGORY,
            cls.SOURCE,
            cls.DWELLINGS,
            cls.DEV_AREA_HA,
            cls.AREA_IN_NN_CATCHMENT,
            cls.NN_CATCHMENT,
            cls.DEV_SUBCATCHMENT,
            cls.MAJORITY_LPA,
            cls.MAJORITY_WWTW_ID,
            cls.WWTW_NAME,
            cls.WWTW_SUBCATCHMENT,
            cls.N_LU_UPLIFT,
            cls.P_LU_UPLIFT,
            cls.N_LU_POST_SUDS,
            cls.P_LU_POST_SUDS,
            cls.OCC_RATE,
            cls.WATER_USAGE_L_DAY,
            cls.LITRES_USED,
            cls.NITROGEN_2025_2030,
            cls.NITROGEN_2030_ONWARDS,
            cls.PHOSPHORUS_2025_2030,
            cls.PHOSPHORUS_2030_ONWARDS,
            cls.N_WWTW_TEMP,
            cls.P_WWTW_TEMP,
            cls.N_WWTW_PERM,
            cls.P_WWTW_PERM,
            cls.N_TOTAL,
            cls.P_TOTAL,
        ]


DEFAULT_CONFIG = AssessmentConfig()


class GcnConfig(BaseSettings):
    """Configuration for GCN (Great Crested Newt) impact assessment."""

    model_config = SettingsConfigDict(
        env_prefix="GCN_",
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    buffer_distance_m: int = Field(
        default=250, ge=0, description="Buffer distance around RLB (metres)"
    )
    pond_buffer_distance_m: int = Field(
        default=250, ge=0, description="Buffer distance around ponds (metres)"
    )
    merge_distance_m: int = Field(
        default=500,
        ge=0,
        description="Sites within this distance create single buffer (metres)",
    )
    precision_grid_size: float = Field(
        default=0.0001,
        gt=0,
        description="Coordinate precision grid size (metres, 0.1mm matches ArcGIS XY Resolution)",
    )
    target_crs: str = Field(
        default="EPSG:27700",
        description="British National Grid coordinate reference system",
    )


DEFAULT_GCN_CONFIG = GcnConfig()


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


class SpatialCacheConfig(BaseSettings):
    """Configuration for the in-memory spatial query cache."""

    model_config = SettingsConfigDict(
        env_prefix="SPATIAL_CACHE_",
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    max_size: int = Field(default=256, description="Max number of cached query results")
    ttl_seconds: int = Field(default=3600, description="Cache entry TTL in seconds")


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


class DebugConfig:
    """Debug output configuration.

    WARNING: For local development only. Never enable in production.
    """

    def __init__(
        self,
        enabled: bool = False,
        output_dir: Path = Path(tempfile.gettempdir()) / "iat-debug",
    ):
        self.enabled = enabled
        self.output_dir = output_dir

    @classmethod
    def from_env(cls) -> DebugConfig:
        return cls(
            enabled=os.environ.get("DEBUG_OUTPUT", "false").lower() == "true",
            output_dir=Path(
                os.environ.get(
                    "DEBUG_OUTPUT_DIR", str(Path(tempfile.gettempdir()) / "iat-debug")
                )
            ),
        )
