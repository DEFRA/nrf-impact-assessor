"""Constants shared across the app, and the settings the core library reads: the
spatial query cache and debug output."""

import os
import tempfile
from dataclasses import dataclass
from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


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
