"""notebooks/marimo/postgres.py, run headless in de-tools' marimo container with its
MARIMO_PG_SERVER: the stack's de_readonly role (postgres-init/03-readonly.sql). The notebook lists
the server's databases and runs its default query; writes are refused twice over, by the role and
by the read-only session the notebook opens."""

import json

import pytest
from conftest import Stack

MARIMO = "de-tools-marimo"
NOTEBOOK = "/app/data-engineering/notebooks/marimo/postgres.py"

# Runs the notebook as a script (app.run(): every cell, dropdowns at their defaults), then tries a
# CREATE TABLE in de_apps through the notebook's own engine and through a plain connection as the
# same role. Prints one JSON line.
_RUN = """
import importlib.util, json, os, sys
import sqlalchemy as sa

spec = importlib.util.spec_from_file_location("postgres_notebook", sys.argv[1])
notebook = importlib.util.module_from_spec(spec)
spec.loader.exec_module(notebook)
_, defs = notebook.app.run()

def write(engine):
    try:
        with engine.begin() as conn:
            conn.execute(sa.text("create table stack_write_test (x int)"))
        return "ok"
    except sa.exc.DBAPIError as e:
        return str(e.orig).strip().splitlines()[0]

server = os.environ["MARIMO_PG_SERVER"]
print(json.dumps({
    "databases": defs["databases"],
    "database": defs["database"].value,
    "result": defs["result"].to_dict("records"),
    "notebook_write": write(notebook.engine_for(server, "de_apps")),
    "role_write": write(sa.create_engine(sa.make_url(server).set(database="de_apps"))),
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
    assert {"de_apps", "de_build", "dagster"} <= set(run["databases"])
    assert not {"template0", "template1"} & set(run["databases"])


def test_runs_the_default_query_read_only(run: dict):
    [row] = run["result"]
    assert row["role"] == "de_readonly"
    assert row["database"] == run["database"]
    assert row["read_only"] == "on"


def test_read_only_session_refuses_writes(run: dict):
    assert "read-only transaction" in run["notebook_write"]


def test_role_refuses_writes(run: dict):
    assert "permission denied" in run["role_write"]
