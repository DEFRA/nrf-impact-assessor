"""Read access to the EDPs table."""

from sqlalchemy.orm import Session

from app.models.db import Edp


def get_edp(session: Session, edp_id: int) -> Edp | None:
    """The EDP with this id, or None when there is none."""
    return session.get(Edp, edp_id)
