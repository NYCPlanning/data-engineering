import subprocess
import sys
from pathlib import Path

from dbt.cli.main import dbtRunner, dbtRunnerResult
from dbt.contracts.results import RunExecutionResult

from dcpy.utils.logging import logger


def _invoke_dbt(run_args: list[str]) -> None:
    dbt_cli_call = f"dbt {' '.join(run_args)}"
    logger.info(f"Running '{dbt_cli_call}' ...")
    runner_result: dbtRunnerResult = dbtRunner().invoke(run_args)

    # dbtRunnerResult attributes https://docs.getdbt.com/reference/programmatic-invocations#dbtrunnerresult
    if runner_result.exception:
        raise RuntimeError(runner_result.exception)

    match runner_result.result:
        case RunExecutionResult():
            for r in runner_result.result:
                logger.info(f"{r.node.name}: {r.status}")

    if not runner_result.success:
        logger.error(f"dbt error with args: {dbt_cli_call}")
        raise RuntimeError(
            "dbt invocation completed with at least one handled error (e.g. test failure, model build error)"
        )


def _run_python(module: str) -> None:
    """Run one of the Python geocoding steps in its own process."""
    logger.info(f"Running 'python -m {module}' ...")
    subprocess.run([sys.executable, "-m", module], check=True)


if __name__ == "__main__":
    # dbt packages are installed in the image; install them only when they're missing.
    if not Path("dbt_packages").is_dir():
        _invoke_dbt(["deps"])
    _invoke_dbt(["seed", "--full-refresh"])
    _invoke_dbt(["test", "--select", "source:*"])
    # Everything the geocoding needs (staging, int__geo_inputs, int__parcel_names)
    _invoke_dbt(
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
    _invoke_dbt(["build", "--select", "tag:after_geocode"])
