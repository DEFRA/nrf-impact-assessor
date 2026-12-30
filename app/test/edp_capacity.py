"""Test endpoint for changing an EDP's capacity.

Mounted only when API_TESTING_ENABLED=true, which is off in production. The
journey tests raise the capacity on a shared environment, so the commitment
certificates other runs and manual testing leave behind can't use it up.
"""

import logging
from typing import Annotated

from fastapi import APIRouter, HTTPException, Path, status
from pydantic import Field

from app.common.api_fields import CamelModel as _CamelModel
from app.edps.router import EdpResponse
from app.repositories import edps as store
from app.repositories.engine import get_shared_repository
from app.repositories.repository import Repository

logger = logging.getLogger(__name__)

router = APIRouter()

# The largest value the edps.capacity INTEGER column holds, so a larger one is
# refused as invalid rather than failing in the database
_MAX_CAPACITY = 2_147_483_647


class EdpCapacityUpdate(_CamelModel):
    """The housing units the EDP can commit to."""

    capacity: Annotated[int, Field(gt=0, le=_MAX_CAPACITY, strict=True)]


def _get_repository() -> Repository:
    """Return the process-wide shared Repository."""
    return get_shared_repository()


@router.put(
    "/edps/{edp_id}/capacity",
    response_model_by_alias=True,
    responses={404: {"description": "EDP not found"}},
    summary="Set the housing units an EDP can commit to",
)
def set_edp_capacity(
    edp_id: Annotated[int, Path(gt=0)], body: EdpCapacityUpdate
) -> EdpResponse:
    """Set the EDP's capacity and return the EDP."""
    with _get_repository().session() as session:
        edp = store.set_edp_capacity(session, edp_id, body.capacity)
        if edp is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND, detail=f"No EDP with id {edp_id}"
            )
        session.commit()
        logger.info(f"EDP capacity set: edp_id={edp_id} capacity={body.capacity}")
        return EdpResponse.model_validate(edp)
