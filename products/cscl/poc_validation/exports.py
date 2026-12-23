"""
What QA reads about the build's outputs from recipe.yml's `package` section.

The flat files are the package entries of format dat and csv: each one's `input` (its
exports.tables name, also the production_outputs table it's compared with) and
`filename`, plus what QA needs in its `custom`: qa_group, formatting (the text_formatting
layout prod's file is parsed with) and compare_file. The FGDB layers are the fgdb
entries' layers, each read from the build's parquet (its `input`).

Both validation paths need the compare_file rule: validate_outputs.sh compares a build's
local output, run_validation.py compares one already published. Keeping the rule here
stops the two from disagreeing about what gets compared.
"""

from dataclasses import dataclass, field
from pathlib import Path

from dcpy.lifecycle.builds import plan
from dcpy.lifecycle.builds.models import PackageFormat, Recipe

COMPARE_FILE = "compare_file"
RECIPE_PATH = Path("recipe.yml")


@dataclass
class FlatFile:
    name: str  # its exports.tables name, and the production_outputs table
    filename: str
    format: str  # "dat" or "csv"
    custom: dict = field(default_factory=dict)


@dataclass
class GdbLayer:
    filename: str  # the packaged FGDB
    layer: str
    input: str  # its exports.tables name: the build's parquet/<input>.parquet
    geometry_type: str | None  # the table's geometry_type filter (e.g. "polygons")


def _recipe(recipe_path: Path) -> Recipe:
    recipe = plan.recipe_from_yaml(recipe_path)
    assert recipe.package, f"{recipe_path} has no package section"
    return recipe


def flat_files(recipe_path: Path = RECIPE_PATH) -> list[FlatFile]:
    """Every packaged dat and csv file, in recipe order."""
    files = []
    for entry in _recipe(recipe_path).package.files:  # type: ignore[union-attr]
        if entry.format not in (PackageFormat.dat, PackageFormat.csv):
            continue
        assert entry.output_filename
        files.append(
            FlatFile(
                name=entry.input_names[0],
                filename=entry.output_filename,
                format=entry.format.value,
                custom=entry.custom,
            )
        )
    return files


def gdb_layers(recipe_path: Path = RECIPE_PATH) -> list[GdbLayer]:
    """Every layer of every packaged FGDB, in recipe order."""
    recipe = _recipe(recipe_path)
    assert recipe.exports
    geometry_types = {t.name: t.geometry_type for t in recipe.exports.tables}
    layers = []
    for entry in recipe.package.files:  # type: ignore[union-attr]
        if entry.format != PackageFormat.fgdb:
            continue
        assert entry.output_filename
        for layer in entry.gdb_layers:
            layers.append(
                GdbLayer(
                    filename=entry.output_filename,
                    layer=layer.layer_name,
                    input=layer.input,
                    geometry_type=geometry_types.get(layer.input),
                )
            )
    return layers


def compares_to_prod(flat_file: FlatFile) -> bool:
    """Whether a flat file is diffed against the production file of the same name."""
    return flat_file.custom.get(COMPARE_FILE, True)


def qa_group(flat_file) -> str:
    """The file's QA display group (custom.qa_group); '' when unset (sorts first)."""
    return (flat_file.custom or {}).get("qa_group", "")


def excluded_filenames(recipe_path: Path = RECIPE_PATH) -> set[str]:
    """Filenames of flat files with no production counterpart to compare against."""
    return {f.filename for f in flat_files(recipe_path) if not compares_to_prod(f)}
