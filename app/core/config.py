"""Settings the core library reads: the spatial query cache and debug output."""

import os
import tempfile
from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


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
