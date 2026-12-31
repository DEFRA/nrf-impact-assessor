"""Every assessment output frame matches the golden files captured on fixture data.

This is the per-PR check that numbers have not moved. It compares every frame
``run()`` returns and every column in it, unlike the legacy baselines, which
cover only some columns. The golden files are only valid against the fixture
data in ``tests/data/fixtures/``, loaded the way CI loads it, so these tests
are marked ``fixture_data``. Recapture them with
``scripts/capture_golden_outputs.py`` only when a change in results is
intended, and say so in the PR.
"""

import pytest
from capture_golden_outputs import (
    SCENARIOS,
    Scenario,
    compare_with_golden,
    run_scenario,
)

from nrf_impact_core.repository import Repository

pytestmark = [pytest.mark.regression, pytest.mark.fixture_data]


@pytest.mark.parametrize("scenario", SCENARIOS, ids=lambda scenario: scenario.name)
def test_outputs_match_golden_files(
    production_repository: Repository, scenario: Scenario
):
    compare_with_golden(run_scenario(production_repository, scenario), scenario)
