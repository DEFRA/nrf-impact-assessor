import subprocess
import sys


def test_crs_module_imports_without_geopandas():
    """The SQS poll loop reads SUPPORTED_CRS and must not pull in geopandas."""
    code = (
        "import sys\n"
        "from nrf_impact_core.spatial.crs import SUPPORTED_CRS\n"
        "assert 27700 in SUPPORTED_CRS and 4326 in SUPPORTED_CRS\n"
        "assert 'geopandas' not in sys.modules\n"
        "assert 'pyproj' not in sys.modules\n"
    )
    subprocess.run([sys.executable, "-c", code], check=True)  # noqa: S603 - fixed code, own interpreter
