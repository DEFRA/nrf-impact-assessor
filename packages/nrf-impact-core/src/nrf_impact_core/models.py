"""ORM models every assessment shares: the declarative Base, the reference
layers and the active-version tracking tables.

``DataLoadHistory.run_id`` references ``public.data_sync_run``, which the
service defines. The reference is by name and only resolves once the
service models are imported, as Alembic and ``app.models.metadata`` do.
"""

from datetime import date, datetime
from typing import Any
from uuid import UUID, uuid4

from geoalchemy2 import Geometry
from sqlalchemy import (
    CheckConstraint,
    Date,
    DateTime,
    Float,
    ForeignKey,
    Integer,
    String,
    UniqueConstraint,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    """Base class for all database models."""


class SpatialLayerMixin:
    """Shared columns for spatial layers with name and JSONB attributes."""

    id: Mapped[UUID] = mapped_column(primary_key=True, default=uuid4)
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, index=True)

    geometry: Mapped[Any] = mapped_column(
        Geometry(geometry_type="GEOMETRY", srid=27700, spatial_index=True),
        nullable=False,
    )

    name: Mapped[str | None] = mapped_column(String, nullable=True, index=True)
    attributes: Mapped[dict[str, Any] | None] = mapped_column(JSONB, nullable=True)

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class CoefficientLayer(Base):
    """Dedicated model for coefficient polygons (~31.4M records)."""

    __tablename__ = "coefficient_layer"
    __table_args__ = {"schema": "public"}

    id: Mapped[UUID] = mapped_column(primary_key=True, default=uuid4)
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, index=True)

    geometry: Mapped[Any] = mapped_column(
        Geometry(geometry_type="MULTIPOLYGON", srid=27700, spatial_index=True),
        nullable=False,
    )

    crome_id: Mapped[str | None] = mapped_column(String, nullable=True, index=True)

    lu_curr_n_coeff: Mapped[float | None] = mapped_column(Float, nullable=True)
    lu_curr_p_coeff: Mapped[float | None] = mapped_column(Float, nullable=True)
    n_resi_coeff: Mapped[float | None] = mapped_column(Float, nullable=True)
    p_resi_coeff: Mapped[float | None] = mapped_column(Float, nullable=True)

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )

    def __repr__(self) -> str:
        return f"<CoefficientLayer(id={self.id}, crome_id={self.crome_id})>"


# ---------------------------------------------------------------------------
# Nutrient mitigation layers
# ---------------------------------------------------------------------------


class WwtwCatchments(SpatialLayerMixin, Base):
    """WwTW (wastewater treatment works) catchment polygons."""

    __tablename__ = "wwtw_catchments"
    __table_args__ = {"schema": "public"}

    def __repr__(self) -> str:
        return f"<WwtwCatchments(id={self.id}, name={self.name})>"


class LpaBoundaries(SpatialLayerMixin, Base):
    """Local planning authority boundary polygons."""

    __tablename__ = "lpa_boundaries"
    __table_args__ = {"schema": "public"}

    def __repr__(self) -> str:
        return f"<LpaBoundaries(id={self.id}, name={self.name})>"


class NnCatchments(SpatialLayerMixin, Base):
    """Nutrient neutrality catchment polygons."""

    __tablename__ = "nn_catchments"
    __table_args__ = {"schema": "public"}

    def __repr__(self) -> str:
        return f"<NnCatchments(id={self.id}, name={self.name})>"


class Subcatchments(SpatialLayerMixin, Base):
    """Sub-catchment polygons."""

    __tablename__ = "subcatchments"
    __table_args__ = {"schema": "public"}

    def __repr__(self) -> str:
        return f"<Subcatchments(id={self.id}, name={self.name})>"


# ---------------------------------------------------------------------------
# GCN assessment layers
# ---------------------------------------------------------------------------


class EdpEdges(SpatialLayerMixin, Base):
    """Environmental designation polygon edges used in GCN assessment."""

    __tablename__ = "edp_edges"
    __table_args__ = {"schema": "public"}

    def __repr__(self) -> str:
        return f"<EdpEdges(id={self.id}, name={self.name})>"


class EdpBoundaryLayer(SpatialLayerMixin, Base):
    """Dedicated model for EDP boundary polygons."""

    __tablename__ = "edp_boundary_layer"
    __table_args__ = {"schema": "public"}

    def __repr__(self) -> str:
        return f"<EdpBoundaryLayer(id={self.id}, name={self.name})>"


class EdpExcludedAreas(SpatialLayerMixin, Base):
    """Buffered SSSI exclusion-area polygons (nutrient EDP)."""

    __tablename__ = "edp_excluded_areas"
    __table_args__ = {"schema": "public"}

    def __repr__(self) -> str:
        return f"<EdpExcludedAreas(id={self.id}, name={self.name})>"


class LookupTable(Base):
    """JSONB-based storage for lookup tables (WwTW, rates)."""

    __tablename__ = "lookup_table"
    __table_args__ = (
        UniqueConstraint("name", "version", name="uq_lookup_name_version"),
        {"schema": "public"},
    )

    id: Mapped[UUID] = mapped_column(primary_key=True, default=uuid4)
    name: Mapped[str] = mapped_column(String, nullable=False, index=True)
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, index=True)

    data: Mapped[list[dict[str, Any]]] = mapped_column(JSONB, nullable=False)
    schema: Mapped[dict[str, str] | None] = mapped_column(JSONB, nullable=True)

    description: Mapped[str | None] = mapped_column(String, nullable=True)
    source: Mapped[str | None] = mapped_column(String, nullable=True)
    license: Mapped[str | None] = mapped_column(String, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )

    def __repr__(self) -> str:
        return f"<LookupTable(id={self.id}, name={self.name}, rows={len(self.data)})>"


class Edp(Base):
    """An Environmental Delivery Plan the levy is charged for.

    Seeded by migration, not by data sync. The id is the EDP_Id the boundary
    layer carries, so it is assigned rather than generated.
    """

    __tablename__ = "edps"
    __table_args__ = (
        CheckConstraint("capacity > 0", name="ck_edps_capacity"),
        {"schema": "public"},
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=False)
    name: Mapped[str] = mapped_column(String, nullable=False)
    start_date: Mapped[date] = mapped_column(Date, nullable=False)
    # The housing units the EDP can commit to
    capacity: Mapped[int] = mapped_column(Integer, nullable=False)

    def __repr__(self) -> str:
        return f"<Edp(id={self.id}, name={self.name})>"


class DataLoadHistory(Base):
    """Per-table audit row for a reload run."""

    __tablename__ = "data_load_history"
    __table_args__ = {"schema": "public"}

    id: Mapped[UUID] = mapped_column(primary_key=True, default=uuid4)
    run_id: Mapped[UUID] = mapped_column(
        ForeignKey("public.data_sync_run.id"), nullable=False
    )
    table_name: Mapped[str] = mapped_column(String, nullable=False)
    s3_key: Mapped[str] = mapped_column(String, nullable=False)
    etag: Mapped[str] = mapped_column(String, nullable=False)
    data_version: Mapped[str | None] = mapped_column(String, nullable=True)
    row_version: Mapped[int | None] = mapped_column(Integer, nullable=True)
    status: Mapped[str] = mapped_column(String, nullable=False)
    status_detail: Mapped[str | None] = mapped_column(String, nullable=True)
    loaded_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class DataActiveVersion(Base):
    """Points at the version of each reference table that reads should use.

    Reads fall back to MAX(version) when no row exists here (see
    nrf_impact_core/active_version.py), so this table only needs a row once a
    reload or rollback has actually run.
    """

    __tablename__ = "data_active_version"
    __table_args__ = {"schema": "public"}

    table_name: Mapped[str] = mapped_column(String, primary_key=True)
    active_version: Mapped[int] = mapped_column(Integer, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
