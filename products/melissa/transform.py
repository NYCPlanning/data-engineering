import json
import os
from pathlib import Path

from dcpy.lifecycle.builds.load import get_build_metadata

PRODUCT_PATH = Path(__file__).parent
OUTPUT_FILENAME = "melissa_geocoded.csv"


def row_limit(config_json: str | None) -> int | None:
    """The build config's `row_limit` (DBT_VARS); 0 or absent means every row."""
    limit = json.loads(config_json or "{}").get("row_limit", 0)
    return limit or None


def build() -> None:
    import pipeline  # needs Geosupport, which unit tests don't have

    load_result = get_build_metadata(PRODUCT_PATH).load_result
    assert load_result, "build_metadata.json has no load_result"
    pipeline.run(
        Path(os.environ["BUILD_ENV_OUTPUT_DIR"]) / OUTPUT_FILENAME,
        Path(os.environ["DUCKDB_PATH"]),
        skip_load=True,
        schema=load_result.build_name,
        corrections_path=PRODUCT_PATH / "data" / "melissa_corrections.csv",
        outside_of_nyc_path=PRODUCT_PATH / "data" / "melissa_outsideofnyc.csv",
        limit=row_limit(os.environ.get("DBT_VARS")),
    )
