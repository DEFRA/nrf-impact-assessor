"""Nutrient assessment settings, physical constants and input column names."""

from dataclasses import dataclass

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


@dataclass(frozen=True)
class PhysicalConstants:
    """Physical and mathematical constants used in impact calculations."""

    CRS_BRITISH_NATIONAL_GRID: str = "EPSG:27700"
    DAYS_PER_YEAR: float = 365.25
    SQUARE_METRES_PER_HECTARE: float = 10_000.0
    MILLIGRAMS_PER_KILOGRAM: float = 1_000_000.0


CONSTANTS = PhysicalConstants()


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


DEFAULT_CONFIG = AssessmentConfig()
