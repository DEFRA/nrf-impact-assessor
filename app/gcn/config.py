"""Great crested newt assessment settings."""

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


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
