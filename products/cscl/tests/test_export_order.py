"""qa__rpl_order checks RPL.txt's row order, so its order must be the export's."""

from pathlib import Path

import yaml

PRODUCT = Path(__file__).parent.parent


def test_qa_rpl_order_uses_the_export_order_by():
    recipe = yaml.safe_load((PRODUCT / "recipe.yml").read_text())
    (rpl,) = [t for t in recipe["exports"]["tables"] if t.get("as") == "rpl"]
    project = yaml.safe_load((PRODUCT / "dbt_project.yml").read_text())
    assert rpl["order_by"] == project["vars"]["rpl_file_order_by"]
