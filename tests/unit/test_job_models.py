"""Unit tests for job message models."""

import pytest
from pydantic import ValidationError

from app.models.job import (
    BoundaryGeojson,
    ImpactAssessmentJob,
    IntersectingEdp,
)
from tests.conftest import (
    EDP_ID,
    EDP_NAME,
    IMPACT_REQUESTED_AT,
    IMPACT_REQUESTED_AT_JSON,
)

# -- Fixtures --

SAMPLE_GEOJSON = {
    "boundaryGeometryOriginal": {
        "type": "Polygon",
        "coordinates": [
            [
                [582814.93, 328188.89],
                [582808.89, 328203.73],
                [582824.96, 328210.17],
                [582830.09, 328197.00],
                [582814.93, 328188.89],
            ]
        ],
    },
    "intersectingEdps": [{"label": EDP_NAME, "edpId": EDP_ID}],
}


# -- Quote payload tests --


def test_quote_payload_from_camel_case():
    """Parse a quote payload with camelCase keys as sent by nrf-backend."""
    payload = {
        "reference": "NRL-000001",
        "boundaryGeojson": SAMPLE_GEOJSON,
        "developmentTypes": ["housing"],
        "housingUnits": 25,
        "wasteWaterTreatmentWorksId": "123",
        "impactRequestedAt": IMPACT_REQUESTED_AT_JSON,
    }

    job = ImpactAssessmentJob.model_validate(payload)

    assert job.reference == "NRL-000001"
    assert job.boundary_geojson is not None
    assert job.boundary_geojson.boundary_geometry_original["type"] == "Polygon"
    assert len(job.boundary_geojson.intersecting_edps) == 1
    assert job.boundary_geojson.intersecting_edps[0].label == EDP_NAME
    assert job.development_types == ["housing"]
    assert job.residential_building_count == 25
    assert job.waste_water_treatment_works_id == "123"


def test_quote_payload_invalid_reference():
    """Invalid reference format raises ValidationError."""
    with pytest.raises(ValidationError) as exc_info:
        ImpactAssessmentJob(
            reference="INVALID-REF", impact_requested_at=IMPACT_REQUESTED_AT
        )

    assert [error["loc"] for error in exc_info.value.errors()] == [("reference",)]


def test_quote_payload_json_roundtrip():
    """JSON serialization/deserialization preserves quote fields."""
    payload = {
        "reference": "NRL-000001",
        "boundaryGeojson": SAMPLE_GEOJSON,
        "developmentTypes": ["housing"],
        "housingUnits": 25,
        "impactRequestedAt": IMPACT_REQUESTED_AT_JSON,
    }

    job = ImpactAssessmentJob.model_validate(payload)
    json_str = job.model_dump_json(by_alias=True)
    job_restored = ImpactAssessmentJob.model_validate_json(json_str)

    assert job_restored.reference == "NRL-000001"
    assert job_restored.boundary_geojson is not None
    assert job_restored.residential_building_count == 25


# -- BoundaryGeojson tests --


def test_boundary_geojson_from_alias():
    """BoundaryGeojson parses camelCase aliases."""
    bg = BoundaryGeojson.model_validate(SAMPLE_GEOJSON)

    assert bg.boundary_geometry_original["type"] == "Polygon"
    assert len(bg.intersecting_edps) == 1
    assert bg.intersecting_edps[0].label == EDP_NAME


def test_intersecting_edp():
    """IntersectingEdp model holds the EDP id and label."""
    edp = IntersectingEdp.model_validate({"label": "Test EDP", "edpId": EDP_ID})
    assert edp.edp_id == EDP_ID
    assert edp.label == "Test EDP"


@pytest.mark.parametrize("edp_id", [None, 0, "abc", True, 1.0])
def test_intersecting_edp_requires_a_positive_edp_id(edp_id):
    """The callback identifies the EDP the boundary check named, so a job
    without its id cannot be attributed."""
    payload = {"label": "Test EDP", "edpId": edp_id}

    with pytest.raises(ValidationError, match="edpId"):
        IntersectingEdp.model_validate(payload)


def test_intersecting_edp_requires_the_edp_id_key():
    """A message with no `edpId` at all, such as one queued before the id was
    added, is rejected: it is safe only while there is no production data."""
    payload = {"label": "Test EDP"}

    with pytest.raises(ValidationError, match="edpId"):
        IntersectingEdp.model_validate(payload)


def test_intersecting_edp_ignores_retired_fields():
    """Fields `/check-boundary` no longer emits are ignored.

    It used to emit `n2k_site_name` and the EDP/intersection polygons. Messages
    queued before `edpId` was added are rejected for the missing id, so this
    covers a sender that still adds the retired fields alongside it.
    """
    edp = IntersectingEdp.model_validate(
        {
            "label": "Test EDP",
            "edpId": EDP_ID,
            "n2k_site_name": "Test Site",
            "edp_geometry": {"type": "Polygon", "coordinates": []},
            "intersection_geometry": {"type": "Polygon", "coordinates": []},
        }
    )

    assert edp.label == "Test EDP"
    assert not hasattr(edp, "n2k_site_name")


# -- Catchments on the intersecting EDPs --


def test_catchments_on_the_job_are_ignored():
    """The backend still sends them; the callback recomputes instead, so the
    model must tolerate the key without carrying it."""
    edp = IntersectingEdp.model_validate(
        {
            "label": "Norfolk Fens east",
            "edpId": EDP_ID,
            "catchments": [{"label": "Broads SAC", "catchmentId": "1042"}],
        }
    )

    assert edp.label == "Norfolk Fens east"
    assert not hasattr(edp, "catchments")


def test_job_parses_the_impact_request_time():
    job = ImpactAssessmentJob.model_validate(
        {"reference": "NRL-000001", "impactRequestedAt": IMPACT_REQUESTED_AT_JSON}
    )

    assert job.impact_requested_at == IMPACT_REQUESTED_AT


def test_job_with_a_reference_requires_the_impact_request_time():
    with pytest.raises(ValidationError, match="impactRequestedAt is required"):
        ImpactAssessmentJob.model_validate({"reference": "NRL-000001"})


def test_job_without_a_reference_needs_no_impact_request_time():
    job = ImpactAssessmentJob.model_validate({"housingUnits": 25})

    assert job.impact_requested_at is None


def test_job_rejects_an_impact_request_time_without_an_offset():
    payload = {
        "reference": "NRL-000001",
        "impactRequestedAt": IMPACT_REQUESTED_AT_JSON.removesuffix("Z"),
    }

    with pytest.raises(ValidationError, match="impactRequestedAt"):
        ImpactAssessmentJob.model_validate(payload)
