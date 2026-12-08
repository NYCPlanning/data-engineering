"""Every non-Python file under a python/* package's dcpy/ ships in its wheel: it's matched by the
package's `[tool.setuptools.package-data]`. Docs (*.md) are the exception. Checked against the
config rather than by building wheels (same globs setuptools expands), so it's fast and offline."""

import tomllib
from pathlib import Path

import pytest

PYTHON_DIR = Path(__file__).resolve().parents[2]
PACKAGES = sorted(p.parent for p in PYTHON_DIR.glob("*/pyproject.toml"))
NOT_SHIPPED = {".md"}  # documentation beside the code


def _data_files(package_dir: Path) -> set[Path]:
    return {
        f
        for f in (package_dir / "dcpy").rglob("*")
        if f.is_file()
        and f.suffix not in {".py", ".pyc", *NOT_SHIPPED}
        and "__pycache__" not in f.parts
    }


def _shipped(package_dir: Path) -> set[Path]:
    config = tomllib.loads((package_dir / "pyproject.toml").read_text())
    package_data = config.get("tool", {}).get("setuptools", {}).get("package-data", {})
    shipped: set[Path] = set()
    for package, patterns in package_data.items():
        root = package_dir.joinpath(*package.split("."))
        for pattern in patterns:
            for match in root.glob(pattern):
                # `dir/**` matches directories under Path.glob; setuptools ships their files
                shipped |= {f for f in match.rglob("*")} if match.is_dir() else {match}
    return shipped


def test_found_the_packages():
    assert {"connectors", "gde", "lifecycle", "services", "utils"} <= {
        p.name for p in PACKAGES
    }


@pytest.mark.parametrize("package_dir", PACKAGES, ids=lambda p: p.name)
def test_package_data_ships_every_data_file(package_dir: Path):
    missing = _data_files(package_dir) - _shipped(package_dir)
    assert not missing, (
        f"Not in {package_dir.name}'s [tool.setuptools.package-data]: "
        + ", ".join(str(f.relative_to(package_dir)) for f in sorted(missing))
    )
