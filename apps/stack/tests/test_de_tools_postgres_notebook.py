"""notebooks/marimo/postgres.py, run headless in de-tools' marimo container with its
BUILD_ENGINE_SERVER: it lists the server's databases and runs its query."""

import json

import pytest
from conftest import Stack

MARIMO = "de-tools-marimo"
NOTEBOOK = "/app/data-engineering/notebooks/marimo/postgres.py"

# Runs the notebook as a script (app.run(): every cell, the dropdown at its default) and prints
# one JSON line.
_RUN = """
import importlib.util, json, sys

spec = importlib.util.spec_from_file_location("postgres_notebook", sys.argv[1])
notebook = importlib.util.module_from_spec(spec)
spec.loader.exec_module(notebook)
_, defs = notebook.app.run()
print(json.dumps({
    "databases": list(defs["database"].options),
    "database": defs["database"].value,
    "rows": len(defs["result"]),
}, default=str))
"""


@pytest.fixture(scope="module")
def run(stack: Stack) -> dict:
    running = stack.run("ps", "--status", "running", "--services").stdout.split()
    if MARIMO not in running:
        pytest.fail(f"{MARIMO} isn't running")
    out = stack.exec(MARIMO, "python", "-c", _RUN, NOTEBOOK).stdout
    return json.loads(out.strip().splitlines()[-1])


def test_lists_databases(run: dict):
    assert {"postgres", "de_apps", "de_build", "dagster"} <= set(run["databases"])
    assert not {"template0", "template1"} & set(run["databases"])


def test_runs_its_query(run: dict):
    assert run["database"] == "postgres"
    assert run["rows"] >= 0
