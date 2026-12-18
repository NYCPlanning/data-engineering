import subprocess
import sys
from pathlib import Path

from dcpy.lifecycle.builds.dbt import invoke_dbt
from dcpy.utils.logging import logger


def _run_python(module: str) -> None:
    """Run one of the Python geocoding steps in its own process."""
    logger.info(f"Running 'python -m {module}' ...")
    subprocess.run([sys.executable, "-m", module], check=True)


if __name__ == "__main__":
    # dbt packages are installed in the image; install them only when they're missing.
    if not Path("dbt_packages").is_dir():
        invoke_dbt(["deps"])
    invoke_dbt(["seed", "--full-refresh"])
    invoke_dbt(["test", "--select", "source:*"])
    # Everything the geocoding needs (staging, int__geo_inputs, int__parcel_names)
    invoke_dbt(
        [
            "build",
            "--select",
            "staging",
            "intermediate",
            "--exclude",
            "tag:after_geocode",
        ]
    )
    # Geosupport: writes dcas_ipis_geocodes and geo_qaqc, which dbt reads as sources
    _run_python("python.geocode")
    _run_python("python.geo_qaqc")
    # Everything after geocoding: int__colp, corrections, uid, colp and the QAQC tables
    invoke_dbt(["build", "--select", "tag:after_geocode"])
