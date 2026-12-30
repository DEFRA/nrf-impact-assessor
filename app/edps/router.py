"""EDP endpoints: list the EDPs and read one, including the housing units
each can commit to."""

from datetime import date
from typing import Annotated

from fastapi import APIRouter, HTTPException, Path, status
from pydantic import ConfigDict

from app.common.api_fields import CamelModel as _CamelModel
from app.repositories import edps as store
from app.repositories.engine import get_shared_repository
from app.repositories.repository import Repository

router = APIRouter()


class EdpResponse(_CamelModel):
    """An EDP and the housing units it can commit to."""

    model_config = ConfigDict(frozen=True, from_attributes=True)

    id: int
    name: str
    start_date: date
    capacity: int


def _get_repository() -> Repository:
    """Return the process-wide shared Repository."""
    return get_shared_repository()


@router.get(
    "/edps",
    response_model_by_alias=True,
    summary="List every EDP, including the housing units each can commit to",
)
def list_edps() -> list[EdpResponse]:
    """Return every EDP, in id order."""
    with _get_repository().session() as session:
        return [EdpResponse.model_validate(edp) for edp in store.list_edps(session)]


@router.get(
    "/edps/{edp_id}",
    response_model_by_alias=True,
    responses={404: {"description": "EDP not found"}},
    summary="Get an EDP, including the housing units it can commit to",
)
def get_edp(edp_id: Annotated[int, Path(gt=0)]) -> EdpResponse:
    """Return the EDP with this id."""
    with _get_repository().session() as session:
        edp = store.get_edp(session, edp_id)
        if edp is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND, detail=f"No EDP with id {edp_id}"
            )
        return EdpResponse.model_validate(edp)
