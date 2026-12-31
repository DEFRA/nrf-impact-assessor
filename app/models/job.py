"""Job message schema for SQS-based worker coordination."""

from typing import Self

from pydantic import AwareDatetime, BaseModel, Field, model_validator


class IntersectingEdp(BaseModel):
    """An EDP that intersects with the development boundary.

    `/check-boundary` no longer emits `n2k_site_name` (it duplicated `label`)
    or the EDP/intersection polygons. Pydantic ignores unknown keys, so the
    catchments the backend sends alongside the label are ignored here: the
    callback recomputes them rather than echoing them back. The EDP is
    identified by `edpId`, as the boundary check reported it; `label` is only
    its display name. Messages queued before `edpId` was added have no id and
    are rejected, which is safe only while there is no production data.
    """

    label: str
    edp_id: int = Field(alias="edpId", gt=0, strict=True)

    model_config = {"populate_by_name": True}


class BoundaryGeojson(BaseModel):
    """Boundary geometry and intersecting EDPs from nrf-backend."""

    boundary_geometry_original: dict = Field(alias="boundaryGeometryOriginal")
    intersecting_edps: list[IntersectingEdp] = Field(alias="intersectingEdps")

    model_config = {"populate_by_name": True}


class ImpactAssessmentJob(BaseModel):
    """SQS message schema for impact assessment jobs.

    Quote payload from nrf-backend, delivered via SNS → SQS. `boundaryGeojson`
    is required; all other fields are optional so malformed messages can still
    be parsed for logging/DLQ.
    """

    reference: str | None = Field(default=None, pattern=r"^NRL-\d{6}$")
    boundary_geojson: BoundaryGeojson | None = Field(
        default=None, alias="boundaryGeojson"
    )
    development_types: list[str] | None = Field(default=None, alias="developmentTypes")
    residential_building_count: int | None = Field(
        default=None, ge=1, alias="housingUnits"
    )
    people_count: int | None = Field(default=None, ge=1, alias="peopleCount")
    waste_water_treatment_works_id: str | None = Field(
        default=None, alias="wasteWaterTreatmentWorksId"
    )
    trace_id: str | None = Field(default=None, alias="traceId")
    # When nrf-backend requested this assessment. Echoed in the callback so the
    # backend can ignore one that does not answer its latest request, and required
    # with a reference, since the backend rejects a callback without it.
    impact_requested_at: AwareDatetime | None = Field(
        default=None, alias="impactRequestedAt"
    )

    @model_validator(mode="after")
    def _require_request_time_with_reference(self) -> Self:
        if self.reference is not None and self.impact_requested_at is None:
            msg = "impactRequestedAt is required when the job has a reference"
            raise ValueError(msg)
        return self

    model_config = {
        "populate_by_name": True,
        "json_schema_extra": {
            "example": {
                "reference": "NRL-000001",
                "boundaryGeojson": {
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
                    "intersectingEdps": [
                        {
                            "label": "Norfolk: Broads Special Area of Conservation (SAC) (Yare and Bure), Broadland Ramsar and River Wensum SAC Environmental Delivery Plan addressing nutrient pollution (2027 to 2037)",
                            "edpId": 1,
                        }
                    ],
                },
                "developmentTypes": ["housing"],
                "housingUnits": 25,
                "impactRequestedAt": "2026-12-18T11:55:00.123Z",
            }
        },
    }
