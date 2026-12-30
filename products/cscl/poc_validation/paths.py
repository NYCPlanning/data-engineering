"""Where the validation scripts read dev and prod files and write their results.

They run as the build's QA stage (`dcpy lifecycle builds qa run`), which sets BUILD_DIR,
PACKAGE_DIR and QA_DIR. Dev tables are the build's parquet (BUILD_DIR/parquet/, the
recipe's exports.tables); dev flat files are the packaged flat_files.zip, unpacked into
QA_DIR/dev_files (unpack_flat_files.py); prod files and results live in the QA dir.
PARQUET_DIR, DATASET_FILES_DIR, PROD_FILES_DIR and VALIDATION_DIR override them.
validate_outputs.sh mirrors this.
"""

import os
from pathlib import Path


def _stage_dir(name: str) -> Path:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(
            f"{name} is not set: run this as the QA stage (dcpy lifecycle builds qa run)"
        )
    return Path(value)


# the package's flat files: package/flat_files/dataset_files/flat_files.zip
FLAT_FILES_ZIP = Path("flat_files") / "dataset_files" / "flat_files.zip"


def dataset_files_dir() -> Path:
    """The dev flat files, unpacked from the package (unpack_flat_files.py)."""
    if os.environ.get("DATASET_FILES_DIR"):
        return Path(os.environ["DATASET_FILES_DIR"])
    return _stage_dir("QA_DIR") / "dev_files"


def flat_files_zip() -> Path:
    return _stage_dir("PACKAGE_DIR") / FLAT_FILES_ZIP


def parquet_dir() -> Path:
    """The build's tables (exports.tables): <name>.parquet each."""
    if os.environ.get("PARQUET_DIR"):
        return Path(os.environ["PARQUET_DIR"])
    return _stage_dir("BUILD_DIR") / "parquet"


def prod_files_dir() -> Path:
    if os.environ.get("PROD_FILES_DIR"):
        return Path(os.environ["PROD_FILES_DIR"])
    return _stage_dir("QA_DIR") / "prod"


def validation_dir() -> Path:
    if os.environ.get("VALIDATION_DIR"):
        return Path(os.environ["VALIDATION_DIR"])
    return _stage_dir("QA_DIR") / "validation_output"
