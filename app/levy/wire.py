"""The levy calculation as nrf-backend and nrf-frontend receive it.

LevyWire holds the fields shared by the recalculate endpoint response and the
quote PATCH payload, so the audit fields the frontend relays at check your
answers and the ones sent when a quote is created cannot drift apart.
LevyRecalculationResponse adds the EDP for the recalculate endpoint.
"""

from datetime import datetime

from pydantic import BaseModel, ConfigDict
from pydantic.alias_generators import to_camel

from app.calculators.levy import LevyCalculation


class LevyWire(BaseModel):
    """A levy calculation with every audit field, camelCase on the wire."""

    model_config = ConfigDict(
        frozen=True, alias_generator=to_camel, populate_by_name=True
    )

    calculation_date: datetime
    provisional_amount: float
    inflation_adjusted_amount: float
    original_base_amount: float
    base_charge_per_unit: float
    original_base_charge_per_unit: float
    calculator_version: int
    units: int

    @classmethod
    def from_calculation(
        cls, levy: LevyCalculation, calculated_at: datetime
    ) -> LevyWire:
        """calculated_at is the moment of calculation; levy.calculation_date
        is only the date the price was looked up for.

        The original base amount and charge per unit are stubs until the
        calculator records them: they repeat the base price in force and the
        provisional amount.
        """
        return cls(
            calculation_date=calculated_at,
            provisional_amount=float(levy.provisional_amount),
            inflation_adjusted_amount=float(levy.inflation_adjusted_amount),
            original_base_amount=float(levy.original_base_amount),
            base_charge_per_unit=float(levy.base_price_per_unit),
            original_base_charge_per_unit=float(levy.original_base_price_per_unit),
            calculator_version=levy.calculator_version,
            units=levy.units,
        )


class LevyRecalculationResponse(LevyWire):
    """The recalculate endpoint response: the levy and the EDP it priced, so
    nrf-backend saves the EDP from the same response as the amounts."""

    edp_id: int
    edp_name: str

    @classmethod
    def from_calculation(
        cls, levy: LevyCalculation, calculated_at: datetime
    ) -> LevyRecalculationResponse:
        """The levy with its EDP's id and current name."""
        wire = LevyWire.from_calculation(levy, calculated_at)
        return cls(**wire.model_dump(), edp_id=levy.edp_id, edp_name=levy.edp_name)
