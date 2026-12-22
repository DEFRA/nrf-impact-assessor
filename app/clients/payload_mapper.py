"""Map assessment results to nrf-backend PATCH /quotes/{reference} payload."""

import logging
from datetime import datetime

from app.clients.bands import get_band
from app.models.domain import ImpactAssessmentResult
from app.models.job import IntersectingEdp

logger = logging.getLogger(__name__)


def _amount_block(value: float) -> dict:
    band = get_band(value)
    return {
        "amount": value,
        "unit": "mg/I TP",
        "band": {"min": band, "max": band},
    }


def _impact_block(n_total: float, p_total: float) -> dict:
    return {
        "nitrogenTotal": _amount_block(round(n_total, 2)),
        "phosphorusTotal": _amount_block(round(p_total, 2)),
    }


def _edp_entry(
    job_edp: IntersectingEdp,
    result: ImpactAssessmentResult,
    catchments: list[dict],
) -> dict:
    return {
        "edpId": job_edp.edp_id,
        "edpName": job_edp.label,
        "impact": _impact_block(
            result.total.nitrogen_total_kg_yr,
            result.total.phosphorus_total_kg_yr,
        ),
        "catchments": catchments,
        "fullOutput": result.model_dump(mode="json"),
    }


def build_quote_patch_payload(
    results: list[ImpactAssessmentResult],
    intersecting_edps: list[IntersectingEdp],
    catchments: list[dict] | None = None,
    *,
    impact_requested_at: datetime | None = None,
) -> dict | None:
    """Build the PATCH body for nrf-backend from assessment results.

    One entry per EDP, not per NN catchment. A single EDP spans several NN
    catchments (the Norfolk EDP covers both Broads and Wensum), and the
    per-catchment figures are development-level totals rather than a split, so
    emitting one entry per catchment put a catchment name in an EDP field and
    repeated the same totals — which nrf-backend's `getLevyAmount` then sums.

    Args:
        results: Assessment results (typically one per development).
        intersecting_edps: The EDPs the boundary intersects, taken from the
            job's `intersectingEdps`.
        catchments: The boundary's NN catchments, as computed by
            find_intersecting_catchments against the same data version the
            assessment ran on.
        impact_requested_at: The job's `impactRequestedAt`, echoed back so
            nrf-backend can ignore a callback older than its latest request.
            Omitted when the job has none.

    Returns:
        Dict matching the nrf-backend PATCH /quotes/{reference} schema, or None
        when there is nothing to send: no results, no catchment impacts, or
        the EDPs cannot be identified. The caller must not PATCH then.
    """
    if not results:
        return None

    result = results[0]
    if not result.catchment_impacts:
        return None

    if not intersecting_edps:
        logger.error("No intersecting EDPs on the job, cannot name the EDP entry")
        return None

    if len(intersecting_edps) > 1:
        # The totals are per development, so they cannot be divided between
        # EDPs. Sending them all the full figures would over-charge.
        labels = ", ".join(edp.label for edp in intersecting_edps)
        logger.error(
            f"Boundary intersects {len(intersecting_edps)} EDPs ({labels}); "
            "impacts cannot be attributed per EDP, skipping callback payload"
        )
        return None

    payload: dict = {
        "edps": [_edp_entry(intersecting_edps[0], result, catchments or [])]
    }
    if impact_requested_at is not None:
        payload["impactRequestedAt"] = impact_requested_at.isoformat()
    return payload
