"""ORM models for the GCN reference layers."""

from nrf_impact_core.models import Base, SpatialLayerMixin


class GcnRiskZones(SpatialLayerMixin, Base):
    """GCN (great crested newt) risk zone polygons (red/amber/green)."""

    __tablename__ = "gcn_risk_zones"
    __table_args__ = {"schema": "public"}

    def __repr__(self) -> str:
        return f"<GcnRiskZones(id={self.id}, name={self.name})>"


class GcnPonds(SpatialLayerMixin, Base):
    """National ponds dataset used for GCN assessment."""

    __tablename__ = "gcn_ponds"
    __table_args__ = {"schema": "public"}

    def __repr__(self) -> str:
        return f"<GcnPonds(id={self.id}, name={self.name})>"
