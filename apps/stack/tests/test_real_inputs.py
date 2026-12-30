"""Real product builds on the stack (README.md, "Build a real product with real inputs"):

- `dcpy postgres-schemas ensure` creates a missing product build database, with PostGIS.
- The input stores, re-registered as DigitalOcean's (dcpy.gde.registrations.
  use_digitalocean_inputs, what docker-compose.real-inputs.yml turns on), read DO_S3_*'s bucket
  and refuse writes. Here DO_S3_* is the stack's stand-in, digitalocean-recipes behind the gateway.
- Comprehensive: build_product.sh builds template end to end, launched from de-tools.
"""

import json
import os
import subprocess

import pytest
from conftest import STACK_DIR, Stack

DATABASE = "ztl"  # zoningtaxlots' build database, in dcpy/gde/postgres_schemas.yml

_DO_INPUTS = """
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from dcpy.gde import registrations
from dcpy.lifecycle.connector_registry import connectors

registrations.use_digitalocean_inputs(origin="test")
datasets = connectors["edm.recipes.datasets"]
refused = []
with TemporaryDirectory() as tmp:
    src = Path(tmp) / "f.txt"
    src.write_text("x")
    for name in ["edm.recipes.datasets", "edm.recipes.raw_datasets", "edm.private"]:
        try:
            connectors[name].storage.push("stack_real_inputs_test/1/f.txt", filepath=src)
        except PermissionError:
            refused.append(name)
print(json.dumps({
    "root": str(datasets.storage.storage.root_path),
    "versions": datasets.list_versions("stack_do_seed"),
    "refused": refused,
}))
"""


def test_ensure_creates_a_missing_build_database(stack: Stack):
    stack.sql("postgres", f'drop database if exists "{DATABASE}" with (force)')
    try:
        out = stack.dcpy("postgres-schemas", "ensure").stdout
        assert DATABASE in out.split()
        assert ["postgis"] in stack.sql(DATABASE, "select extname from pg_extension")
        # Again: nothing to create.
        assert DATABASE not in stack.dcpy("postgres-schemas", "ensure").stdout.split()
    finally:
        stack.sql("postgres", f'drop database if exists "{DATABASE}" with (force)')


def test_input_stores_from_digitalocean_are_read_only(stack: Stack):
    found = json.loads(stack.python(_DO_INPUTS))
    assert found["root"].rstrip("/") == "s3://digitalocean-recipes/datasets"
    assert found["versions"] == ["20250601"]
    assert found["refused"] == [
        "edm.recipes.datasets",
        "edm.recipes.raw_datasets",
        "edm.private",
    ]
    assert not stack.list_blob(
        "digitalocean-recipes", "datasets/stack_real_inputs_test/"
    )


@pytest.mark.comprehensive
def test_build_product_script_builds_template(stack: Stack):
    before = set(stack.list_blob("builds", "template/"))
    result = subprocess.run(
        [str(STACK_DIR / "build_product.sh"), "template"],
        capture_output=True,
        text=True,
        env={**os.environ, "STACK_BUILD_TIMEOUT": "1200"},
    )
    assert result.returncode == 0, result.stdout[-5000:] + result.stderr[-5000:]
    assert "Inputs: the stack's seed" in result.stdout
    new = set(stack.list_blob("builds", "template/")) - before
    assert any(k.endswith("/build/build_metadata.json") for k in new), sorted(new)
