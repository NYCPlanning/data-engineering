"""template's package module (the recipe's `package` entry with `module: package.py`): what
the declarative formats don't cover. dcpy.lifecycle.builds.packaging.run_module calls
`package` once per dataset the entry names."""

from pathlib import Path

import pyarrow.parquet as pq

from dcpy.lifecycle.builds import tables
from dcpy.lifecycle.builds.models import PackageFile


def package(inputs: Path, output: Path, entry: PackageFile) -> None:
    """A readme in the dataset's attachments: the boroughs and their place counts."""
    rows = pq.read_table(tables.parquet_path(inputs, entry.input_names[0])).to_pylist()
    lines = [f"{output.name}: places by borough", ""] + [
        f"{row['borough'] or 'unknown'}: {row['places_count']}" for row in rows
    ]
    readme = output / "attachments" / "readme.txt"
    readme.parent.mkdir(parents=True, exist_ok=True)
    readme.write_text("\n".join(lines) + "\n")
