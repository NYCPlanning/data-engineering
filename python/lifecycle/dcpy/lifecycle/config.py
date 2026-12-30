import os
from os import environ as env
from pathlib import Path

from dcpy import configuration
from dcpy.utils.logging import logger

DATA_DIR_ENV = "DCPY_LIFECYCLE_DATA_DIR"
# Where builds keep the datasets they pull (dcpy.lifecycle.input_cache). Unset, it's the
# `builds/load` stage folder under the data dir, as it always was.
CACHE_DIR_ENV = "DCPY_LIFECYCLE_CACHE_DIR"


def _set_default_conf():
    ## the default is a little sparse at the moment, and a little duplicative
    ## (ie each `local_data_path` is just the `stage` name.)
    data_path = env.get(DATA_DIR_ENV)
    if not data_path:
        # Repo convention: lifecycle data goes in a git-ignored .lifecycle/ in the working
        # directory. Set it in the environment so later steps and subprocesses (dbt,
        # separate export/package runs) resolve the same place.
        data_path = str((Path(os.getcwd()) / ".lifecycle").absolute())
        env[DATA_DIR_ENV] = data_path
        logger.warning(
            f"DCPY_LIFECYCLE_DATA_DIR is not set; using (and exporting) {data_path}"
        )

    return {
        "product_metadata": {
            "repo_path": Path(configuration.PRODUCT_METADATA_REPO_PATH).absolute()
            if configuration.PRODUCT_METADATA_REPO_PATH
            else None
        },
        "local_data_path": data_path,
        "stages": {
            "ingest": {
                "default_raw_connector": "edm.recipes.raw_datasets",
                "default_datasets_connector": "edm.recipes.datasets",
                "local_data_path": "ingest",
            },
            "plan": {
                "local_data_path": "plan",
            },
            "builds": {
                "default_recipes_connector": "edm.recipes.datasets",
                "default_builds_connector": "edm.publishing.builds",
                "default_drafts_connector": "edm.publishing.drafts",
                "default_published_connector": "edm.publishing.published",
                "default_plan_connector": "edm.publishing.plan",
                "default_approvals_connector": "approvals",
                # where other teams upload the products we don't build (builds.collect)
                "default_inbox_connector": "inbox",
                "local_data_path": "builds",
                "stages": {
                    "plan": {"local_data_path": "plan"},
                    "load": {"local_data_path": "load"},
                    "build": {"local_data_path": "build"},
                    "qa": {"local_data_path": "qa"},
                },
            },
            "package": {
                "local_data_path": "package",
                "stages": {
                    "assemble": {
                        "local_data_path": "assemble",
                        "default_connectors": {"pull": "bytes", "push": "TODO"},
                    },
                    "qa": {"local_data_path": "qa"},
                },
            },
        },
    }


# Configuration for lifecycle stages (like directories for stage data)
CONF = _set_default_conf()


def set_data_dir(path: Path) -> None:
    """Point this process, and the subprocesses it starts, at another data dir. CONF is read
    when this module is imported, so a process that has imported it already must switch
    through here (dcpy.lifecycle.run_dirs.use does), not by setting the env var alone."""
    env[DATA_DIR_ENV] = str(path)
    CONF["local_data_path"] = str(path)


def input_cache_dir() -> Path:
    """Where builds keep the datasets they pull: DCPY_LIFECYCLE_CACHE_DIR, or else the
    `builds.load` stage folder under the data dir."""
    cache_dir = env.get(CACHE_DIR_ENV)
    return Path(cache_dir) if cache_dir else local_data_path_for_stage("builds.load")


def list_stages():
    stage_names = set()

    # this assumes no sub-sub-stages...
    for stage_name, stage in CONF["stages"].items():
        if "stages" in stage:
            stage_names.update([f"{stage_name}.{s}" for s in stage["stages"].keys()])
        else:
            stage_names.add(stage_name)
    return stage_names


def stage_config(stages: str):
    """Retrieve the configuration for a stage.

    stage should be a dot delmited list of stages.substages.etc, e.g. `package.qa`
    """
    curr_stage: dict = CONF
    for s in stages.split("."):
        curr_stage = curr_stage.get("stages", {}).get(s)
        if not curr_stage:
            raise Exception(f"No such stage {s} found. Full stage path: {stages}")
    return curr_stage


# Env vars that override which registered connector a stage uses, read on every lookup.
CONNECTOR_ENV_VARS = {
    ("builds", "default_recipes_connector"): "DCPY_RECIPES_CONNECTOR",
    ("builds", "default_builds_connector"): "DCPY_BUILDS_CONNECTOR",
    ("builds", "default_drafts_connector"): "DCPY_DRAFTS_CONNECTOR",
    ("builds", "default_published_connector"): "DCPY_PUBLISHED_CONNECTOR",
    ("builds", "default_plan_connector"): "DCPY_PLAN_CONNECTOR",
    ("builds", "default_approvals_connector"): "DCPY_APPROVALS_CONNECTOR",
    ("builds", "default_inbox_connector"): "DCPY_INBOX_CONNECTOR",
    ("ingest", "default_raw_connector"): "DCPY_INGEST_RAW_CONNECTOR",
    ("ingest", "default_datasets_connector"): "DCPY_INGEST_DATASETS_CONNECTOR",
}


def connector_name(stage: str, key: str) -> str:
    """Registry name of the connector a stage uses for `key`: the env var override if set
    (see CONNECTOR_ENV_VARS), else the stage config."""
    env_var = CONNECTOR_ENV_VARS.get((stage, key))
    return (env.get(env_var) if env_var else None) or stage_config(stage)[key]


def local_data_path_for_stage(stages: str) -> Path:
    """Get the combination of `local_data_path`s for a stage.

    This will combine the top-level stage with each intermediate stage
    ie. `builds.plan` -> `.lifecycle/builds/plan/` for the default conf.
    """
    path = Path(CONF["local_data_path"])
    curr_stage: dict = CONF
    for s in stages.split("."):
        curr_stage = curr_stage.get("stages", {}).get(s)
        if not curr_stage:
            raise Exception(f"No such stage {s} found. Full stage path: {stages}")
        path = path / curr_stage["local_data_path"]
    return path


def get_build_dir(product_name: str, version: str) -> Path:
    """Get the build directory path for a product and version.

    Args:
        product_name: Name of the product (e.g., "edde", "cscl")
        version: Build version (e.g., "2024.1.0")

    Returns:
        Path to the build directory: {DCPY_LIFECYCLE_DATA_DIR}/build/{product_name}/{version}
    """
    return local_data_path_for_stage("builds.build") / product_name / version


def get_plan_dir(product_name: str, version: str) -> Path:
    """Get the plan directory path for a product and version.

    Args:
        product_name: Name of the product (e.g., "edde", "cscl")
        version: Plan version/build_name (e.g., "2024.1.0", "2026:main:20260623")

    Returns:
        Path to the plan directory: {DCPY_LIFECYCLE_DATA_DIR}/plan/{product_name}/{version}
    """
    return local_data_path_for_stage("builds.plan") / product_name / version
