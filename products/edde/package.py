"""edde's package module (the recipe's `package` entries with `module: package.py`): its
outputs are folders whose files depend on the build (year bands, PUMAs), which a list of
`copy` entries can't name. dcpy.lifecycle.builds.packaging.run_module calls `package` once
per dataset the entry names."""

import shutil
from pathlib import Path

from dcpy.lifecycle.builds.models import PackageFile


def package(inputs: Path, output: Path, entry: PackageFile) -> None:
    """Copy the build folder's `custom.folder` into the dataset's dataset_files/, every
    file as the build wrote it, keeping its layout."""
    source = inputs / entry.custom["folder"]
    if not source.is_dir():
        raise FileNotFoundError(f"edde build output has no folder {source}")
    shutil.copytree(source, output / "dataset_files", dirs_exist_ok=True)
