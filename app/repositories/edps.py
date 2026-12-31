"""Read access to the EDPs table, and changing an EDP's capacity in testing."""

from sqlalchemy import select
from sqlalchemy.orm import Session

from nrf_impact_core.models import Edp


def get_edp(session: Session, edp_id: int) -> Edp | None:
    """The EDP with this id, or None when there is none."""
    return session.get(Edp, edp_id)


def list_edps(session: Session) -> list[Edp]:
    """Every EDP, in id order."""
    return list(session.scalars(select(Edp).order_by(Edp.id)))


def set_edp_capacity(session: Session, edp_id: int, capacity: int) -> Edp | None:
    """Set the housing units the EDP can commit to. The caller commits.

    Returns None when there is no EDP with this id.
    """
    edp = session.get(Edp, edp_id)
    if edp is None:
        return None
    edp.capacity = capacity
    session.flush()
    return edp
