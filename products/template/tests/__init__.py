import os
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()

# Only the unit tests check these, so the end-to-end tests run without them (apps/stack).
TOY_SECRET_GITHUB = os.environ.get("TOY_SECRET_GITHUB")
TOY_SECRET_1PASSWORD = os.environ.get("TOY_SECRET_1PASSWORD")

TEST_DATA_DIR = Path(__file__).resolve().parent / "test_data"
