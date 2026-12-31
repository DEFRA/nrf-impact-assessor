"""The error every endpoint gives for an EDP id with no EDP."""

from fastapi import HTTPException, status


def edp_not_found(edp_id: int) -> HTTPException:
    """A 404 saying there is no EDP with this id, for the caller to raise."""
    return HTTPException(
        status_code=status.HTTP_404_NOT_FOUND, detail=f"No EDP with id {edp_id}"
    )
