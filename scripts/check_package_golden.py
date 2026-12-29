#!/usr/bin/env python3
"""Compare one installed assessment package's outputs with the golden files.

Run by ``check_package_isolation.py`` inside the package's own environment, so
it must not import ``app``.
"""

import sys
from pathlib import Path

import geopandas as gpd
import pandas as pd
from capture_golden_outputs import (
    GOLDEN_DIR,
    SCENARIOS,
    SORT_COLUMNS,
    read_csv_text,
    to_csv_text,
)

ROOT = Path(__file__).resolve().parent.parent
# The tolerances test_golden_outputs.py uses.
ABSOLUTE_TOLERANCE = 0.01
RELATIVE_TOLERANCE = 0.001


def assessment_class(module: str) -> tuple[str, type] | None:
    if module == "nrf_nutrient":
        from nrf_nutrient.assessment import NutrientAssessment

        return "nutrient", NutrientAssessment
    if module == "nrf_gcn":
        from nrf_gcn.assessment import GcnAssessment

        return "gcn", GcnAssessment
    return None


def main(module: str, database_url: str) -> None:
    found = assessment_class(module)
    if found is None:
        print("no assessment in this package")
        return
    assessment_type, assessment = found

    from nrf_impact_core.repository import Repository

    repository = Repository.from_url(database_url)
    frames = values = 0
    largest = 0.0
    for scenario in SCENARIOS:
        if scenario.assessment_type != assessment_type:
            continue
        metadata = {"unique_ref": f"golden_{scenario.name}"} | {
            key: str(ROOT / value) for key, value in scenario.metadata.items()
        }
        outputs = assessment(
            gpd.read_file(ROOT / scenario.rlb_path), metadata, repository
        ).run()
        golden = sorted((ROOT / GOLDEN_DIR / scenario.name).glob("*.csv"))
        if sorted(outputs) != [path.stem for path in golden]:
            message = f"{scenario.name}: unexpected frames {sorted(outputs)}"
            raise SystemExit(message)
        for path in golden:
            actual = read_csv_text(
                to_csv_text(outputs[path.stem], SORT_COLUMNS[path.stem])
            )
            expected = read_csv_text(path.read_text())
            if list(actual.columns) != list(expected.columns):
                message = f"{path}: unexpected columns {list(actual.columns)}"
                raise SystemExit(message)
            pd.testing.assert_frame_equal(
                actual,
                expected,
                check_dtype=False,
                check_exact=False,
                atol=ABSOLUTE_TOLERANCE,
                rtol=RELATIVE_TOLERANCE,
                obj=str(path),
            )
            numbers = expected.select_dtypes("number").columns
            if len(numbers) and len(expected):
                gap = (actual[numbers] - expected[numbers]).abs().max().max()
                largest = max(largest, 0.0 if pd.isna(gap) else float(gap))
            frames += 1
            values += actual.size
    repository.close()
    print(f"{frames} frames, {values} values match; largest difference {largest:.2g}")


if __name__ == "__main__":
    main(*sys.argv[1:])
