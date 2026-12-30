import os
from pathlib import Path

PRODUCT_PATH = Path(__file__).parent.parent
DATA_PATH = PRODUCT_PATH / "factfinder" / "data"


def output_folder() -> Path:
    return Path(os.environ["BUILD_ENV_OUTPUT_DIR"])
