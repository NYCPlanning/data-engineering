"""PLUTO's package module (recipe-lifecycle-export.yml's `module: package.py` entries): the
version files 06_export.sh writes, which no declarative format covers."""

import zipfile
from pathlib import Path

import pyarrow.parquet as pq

from dcpy.lifecycle.builds import tables
from dcpy.lifecycle.builds.models import PackageFile
from dcpy.lifecycle.package_layout import DATASET_FILES


def version_txt(inputs: Path, output: Path, entry: PackageFile) -> None:
    """The build's version, as dataset_files/<filename>."""
    assert entry.filename
    target = output / DATASET_FILES / entry.filename
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(f"{entry.custom['version']}\n")


def pluto_zip_version(inputs: Path, output: Path, entry: PackageFile) -> None:
    """version.txt in pluto.zip, after pluto.csv: the version, then `wc -l pluto.csv`'s
    line (rows plus the header)."""
    rows = pq.ParquetFile(tables.parquet_path(inputs, entry.input_names[0]))
    lines = rows.metadata.num_rows + 1
    archive = output / DATASET_FILES / entry.custom["archive"]
    with zipfile.ZipFile(archive, "a", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("version.txt", f"{entry.custom['version']}\n{lines} pluto.csv\n")
