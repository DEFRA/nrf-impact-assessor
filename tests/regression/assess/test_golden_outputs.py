"""Every assessment output frame matches the golden files captured on fixture data.

This is the per-PR check that numbers have not moved. It compares every frame
``run()`` returns and every column in it, unlike the legacy baselines, which
cover only some columns. The golden files are only valid against the fixture
data in ``tests/data/fixtures/``, loaded the way CI loads it, so these tests
are marked ``fixture_data``. Recapture them with
``scripts/capture_golden_outputs.py`` only when a change in results is
intended, and say so in the PR.
"""

import pandas as pd
import pytest
from capture_golden_outputs import (
    GOLDEN_DIR,
    SCENARIOS,
    Scenario,
    read_csv_text,
    run_scenario,
)

from app.repositories.repository import Repository

pytestmark = [pytest.mark.regression, pytest.mark.fixture_data]

ABSOLUTE_TOLERANCE = 0.01
RELATIVE_TOLERANCE = 0.001


@pytest.mark.parametrize("scenario", SCENARIOS, ids=lambda scenario: scenario.name)
def test_outputs_match_golden_files(
    production_repository: Repository, scenario: Scenario
):
    outputs = run_scenario(production_repository, scenario)
    golden_files = sorted(GOLDEN_DIR.joinpath(scenario.name).glob("*.csv"))

    assert sorted(outputs) == [path.stem for path in golden_files]

    for path in golden_files:
        actual = read_csv_text(outputs[path.stem])
        expected = read_csv_text(path.read_text())
        assert list(actual.columns) == list(expected.columns), path.name
        pd.testing.assert_frame_equal(
            actual,
            expected,
            check_dtype=False,
            check_exact=False,
            atol=ABSOLUTE_TOLERANCE,
            rtol=RELATIVE_TOLERANCE,
            obj=f"{scenario.name}/{path.name}",
        )
