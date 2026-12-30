from pathlib import Path

import typer
from pipelines import PRODUCT_PATH, acs_manual_update, decennial_manual_update

from dcpy.lifecycle.builds.load import get_build_metadata


def build() -> None:
    load_result = get_build_metadata(PRODUCT_PATH).load_result
    assert load_result, "build_metadata.json has no load_result"
    acs_manual_update.build(load_result)
    decennial_manual_update.build(load_result)


def metadata(excel_file: Path) -> None:
    """Regenerate ACS metadata into factfinder/data/ from Population's workbook."""
    acs_manual_update.run_metadata(excel_file)


if __name__ == "__main__":
    typer.run(metadata)
