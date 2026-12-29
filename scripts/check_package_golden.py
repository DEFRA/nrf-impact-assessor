#!/usr/bin/env python3
"""Compare one installed assessment package's outputs with the golden files.

Run by ``check_package_isolation.py`` inside the package's own environment, so
it must not import ``app``.
"""

import sys
from pathlib import Path

import geopandas as gpd
from capture_golden_outputs import (
    GOLDEN_DIR,
    SCENARIOS,
    SORT_COLUMNS,
    compare_with_golden,
    to_csv_text,
)

ROOT = Path(__file__).resolve().parent.parent


def assessment_class(module: str) -> tuple[str, type]:
    if module == "nrf_nutrient":
        from nrf_nutrient.assessment import NutrientAssessment

        return "nutrient", NutrientAssessment
    if module == "nrf_gcn":
        from nrf_gcn.assessment import GcnAssessment

        return "gcn", GcnAssessment
    message = f"No assessment in {module}"
    raise SystemExit(message)


def main(module: str, database_url: str) -> None:
    from nrf_impact_core.repository import Repository

    assessment_type, assessment = assessment_class(module)
    repository = Repository.from_url(database_url)
    scenarios = [s for s in SCENARIOS if s.assessment_type == assessment_type]
    if not scenarios:
        message = f"No golden scenarios for {assessment_type}"
        raise SystemExit(message)

    values = 0
    for scenario in scenarios:
        metadata = {"unique_ref": f"golden_{scenario.name}"} | {
            key: str(ROOT / value) for key, value in scenario.metadata.items()
        }
        frames = assessment(
            gpd.read_file(ROOT / scenario.rlb_path), metadata, repository
        ).run()
        outputs = {
            name: to_csv_text(frame, SORT_COLUMNS[name])
            for name, frame in frames.items()
        }
        values += compare_with_golden(outputs, scenario, ROOT / GOLDEN_DIR)
    repository.close()
    print(f"{len(scenarios)} scenarios, {values} values match")


if __name__ == "__main__":
    main(*sys.argv[1:])
