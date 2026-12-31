#!/usr/bin/env python3
"""Write every assessment output frame, run on the fixture data, to CSV.

The golden-output regression test reruns the same scenarios and compares
every frame and column with these files, so moving assessment code between
modules or packages cannot change a number without a test failing. The
legacy baselines in ``tests/data/expected/nutrients`` and ``.../gcn`` only
cover some columns, and the full Broads & Wensum one needs the full
reference data.

Capture against a database loaded exactly as CI loads it, and only when a
change in results is intended:

    createdb nrf_impact_golden && psql -d nrf_impact_golden -c 'CREATE EXTENSION postgis'
    DB_DATABASE=nrf_impact_golden uv run alembic upgrade head
    DB_DATABASE=nrf_impact_golden PYTHONPATH=. uv run python scripts/load_data.py \\
        --fixtures-dir tests/data/fixtures/
    DB_DATABASE=nrf_impact_golden PYTHONPATH=. uv run python scripts/capture_golden_outputs.py
"""

import io
import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import geopandas as gpd
import pandas as pd

GOLDEN_DIR = Path("tests/data/expected/golden")
INPUTS_DIR = Path("tests/data/inputs")

ABSOLUTE_TOLERANCE = 0.01
RELATIVE_TOLERANCE = 0.001

# Columns each frame is sorted by, so row order never affects the comparison.
SORT_COLUMNS = {
    "impact_summary": ["rlb_id"],
    "habitat_impact": ["Area", "RZ"],
    "pond_frequency": ["PANS", "Area", "MaxZone", "TmpImp"],
}


@dataclass(frozen=True)
class Scenario:
    name: str
    assessment_type: str
    rlb_path: Path
    metadata: dict[str, Any] = field(default_factory=dict)


SCENARIOS = [
    Scenario(
        "nutrient_single_site",
        "nutrient",
        INPUTS_DIR
        / "nutrients/BnW_small_under_1_hectare/BnW_small_under_1_hectare.shp",
    ),
    Scenario(
        "nutrient_broads_wensum",
        "nutrient",
        INPUTS_DIR / "nutrients/BnW_cleaned_110925/BnW_cleaned_110925.shp",
    ),
    Scenario(
        "gcn_no_survey",
        "gcn",
        INPUTS_DIR / "gcn/SiteBoundaries/SiteBoundary_00001.shp",
    ),
    Scenario(
        "gcn_survey",
        "gcn",
        INPUTS_DIR / "gcn/SiteBoundaries/SiteBoundary_00001.shp",
        {"survey_ponds_path": str(INPUTS_DIR / "gcn/SitePonds/SitePonds_00001.shp")},
    ),
]


def _to_json(value: Any) -> Any:
    if isinstance(value, (list, tuple, dict)):
        return json.dumps(value, default=str)
    return value


def to_csv_text(frame: pd.DataFrame, sort_columns: list[str]) -> str:
    """Serialise a frame in the stable form the golden files hold."""
    frame = pd.DataFrame(frame.drop(columns="geometry", errors="ignore"))
    for column in frame.select_dtypes(include="object").columns:
        frame[column] = frame[column].map(_to_json)
    frame = frame.sort_values(sort_columns, kind="stable").reset_index(drop=True)
    return frame.to_csv(index=False)


def read_csv_text(text: str) -> pd.DataFrame:
    return pd.read_csv(io.StringIO(text), keep_default_na=False, na_values=[""])


def compare_with_golden(
    outputs: dict[str, str], scenario: Scenario, golden_dir: Path = GOLDEN_DIR
) -> int:
    """Raise AssertionError unless outputs match the golden files.

    `outputs` holds each frame as golden CSV text. Returns the number of
    values compared.
    """
    golden_files = sorted(golden_dir.joinpath(scenario.name).glob("*.csv"))
    names = [path.stem for path in golden_files]
    if not names or sorted(outputs) != names:
        message = f"{scenario.name}: expected frames {names}, got {sorted(outputs)}"
        raise AssertionError(message)

    values = 0
    for path in golden_files:
        actual = read_csv_text(outputs[path.stem])
        expected = read_csv_text(path.read_text())
        if list(actual.columns) != list(expected.columns):
            message = f"{path.name}: unexpected columns {list(actual.columns)}"
            raise AssertionError(message)
        pd.testing.assert_frame_equal(
            actual,
            expected,
            check_dtype=False,
            check_exact=False,
            atol=ABSOLUTE_TOLERANCE,
            rtol=RELATIVE_TOLERANCE,
            obj=f"{scenario.name}/{path.name}",
        )
        values += actual.size
    return values


def run_scenario(repository: Any, scenario: Scenario) -> dict[str, str]:
    """Run one scenario and return each output frame as golden CSV text."""
    from app.runner.runner import run_assessment

    frames = run_assessment(
        assessment_type=scenario.assessment_type,
        rlb_gdf=gpd.read_file(scenario.rlb_path),
        metadata={"unique_ref": f"golden_{scenario.name}", **scenario.metadata},
        repository=repository,
    )
    return {
        name: to_csv_text(frame, SORT_COLUMNS[name])
        for name, frame in sorted(frames.items())
    }


def main() -> None:
    from sqlalchemy import create_engine

    from app.config import DatabaseSettings
    from nrf_impact_core.repository import Repository

    repository = Repository(create_engine(DatabaseSettings().connection_url))
    for scenario in SCENARIOS:
        directory = GOLDEN_DIR / scenario.name
        directory.mkdir(parents=True, exist_ok=True)
        for name, text in run_scenario(repository, scenario).items():
            (directory / f"{name}.csv").write_text(text)
            print(f"Wrote {directory / name}.csv")


if __name__ == "__main__":
    main()
