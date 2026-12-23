"""The build's package stage, from a recipe's `package` section.

Each entry of `package.files` is one output file, written to the package folder of each
dataset(-variant) it names: ``{package dir}/{dataset}/dataset_files/{filename}``, or
``attachments/`` (the entry's ``attachment``, or a matched product-metadata file with
``is_metadata``). Inputs are the build's parquet (``exports.tables``, in the build
output's ``parquet/``, see dcpy.lifecycle.builds.tables), or for ``copy`` a file the
transform wrote to the build output.

Formats: parquet (the file as exported), csv (geometry as WKT), shapefile, fgdb (one or
more layers), dat (fixed width, from a layout CSV), and copy. A curved input (one with a
``<name>.arcs.parquet``) is re-curved for fgdb and written from its linear parquet for
every other format. An entry with ``module`` instead of a format runs a function of the
product's (see ``run_module``).

Product metadata (optional): an entry is matched to a product-metadata file when the
product (``package.metadata_product``, default the recipe's product) lists the dataset,
and that dataset has the entry's ``file_id``, or else exactly one file whose filename is
the entry's. A matched shapefile gets its ``.shp.xml``, and each layer of a matched fgdb
its Esri layer documentation. A dataset product metadata lists also gets its OTI data
dictionaries (files of type ``oti_data_dictionary``) in attachments/, and its metadata as
``packaged_metadata.yml``. Anything unmatched is packaged unstamped. Product metadata is
read when the stage runs, so a package carries it as it was at build time.
"""

from __future__ import annotations

import importlib.util
import os
import shutil
import tempfile
import zipfile
from pathlib import Path

from dcpy.geospatial.curves.match import recurve_matched_parquet
from dcpy.geospatial.gdb.write import (
    ParquetLayer,
    layer_geometry_type,
    write_gdb_from_parquet,
)
from dcpy.geospatial.shapefile_write import (
    esri_field_names,
    write_shapefile_from_parquet,
)
from dcpy.lifecycle import product_metadata
from dcpy.lifecycle.builds import config as build_config
from dcpy.lifecycle.builds import export, plan, tables
from dcpy.lifecycle.builds.models import PackageFile, PackageFormat, Recipe
from dcpy.utils import fixed_width
from dcpy.utils.logging import logger

DATASET_FILES = "dataset_files"
ATTACHMENTS = "attachments"
PACKAGED_METADATA = "packaged_metadata.yml"
OTI_DATA_DICTIONARY = "oti_data_dictionary"  # product-metadata file type


class _Metadata:
    """The recipe's product metadata, loaded once, when first asked for."""

    def __init__(self, product: str, version: str | None):
        self.product = product
        self.version = version
        self._org = None
        self._loaded = False
        self._datasets: dict = {}

    def org(self):
        if not self._loaded:
            self._loaded = True
            try:
                self._org = product_metadata.load(version=self.version)
            except Exception as e:
                logger.warning(f"No product metadata ({e}): packaging unstamped")
        return self._org

    def dataset(self, dataset: str):
        """The dataset's product metadata, or None when it has none."""
        if dataset in self._datasets:
            return self._datasets[dataset]
        org = self.org()
        found = None
        if org is None:
            pass
        elif self.product not in org.metadata.products:
            logger.info(f"Product metadata has no product {self.product}")
        else:
            product = org.product(self.product)
            if dataset in product.metadata.datasets:
                found = product.dataset(dataset)
            else:
                logger.info(f"Product metadata has no dataset {self.product}.{dataset}")
        self._datasets[dataset] = found
        return found


def match_file(dataset_md, entry: PackageFile, filename: str | None):
    """The product-metadata file an entry is stamped from: its ``file_id``, else the
    dataset's one file named ``filename``; None when there's none."""
    if dataset_md is None:
        return None
    if entry.file_id:
        return dataset_md.get_file_and_overrides(entry.file_id)
    matches = [f for f in dataset_md.files if f.file.filename == filename]
    return matches[0] if len(matches) == 1 else None


def run_module(
    entry: PackageFile, inputs: Path, output: Path, product_path: Path
) -> None:
    """Run an entry's ``module``: a Python file in the product directory and a function
    in it, ``path.py`` (function ``package``) or ``path.py:function``, called as

        def package(inputs: Path, output: Path, entry: PackageFile) -> None

    ``inputs`` is the build's output folder (its parquet: ``tables.parquet_path(inputs,
    name)``), ``output`` the dataset's package folder (package/{dataset}/: write to its
    dataset_files/ or attachments/), and ``entry`` the recipe entry (``entry.custom``
    for options of the module's own). Called once per dataset the entry names."""
    assert entry.module
    file, _, function = entry.module.partition(":")
    path = product_path / file
    spec = importlib.util.spec_from_file_location(f"_package_{path.stem}", path)
    if spec is None or spec.loader is None:
        raise ImportError(f"Can't load package module {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    getattr(module, function or "package")(inputs=inputs, output=output, entry=entry)


def _to_csv(parquet: Path, target: Path, batch_size: int = 10_000) -> int:
    """Stream a (Geo)Parquet file to CSV, with its geometry as WKT."""
    import json

    import pyarrow as pa
    import pyarrow.csv as pa_csv
    import pyarrow.parquet as pq
    import shapely

    source = pq.ParquetFile(str(parquet))
    geo = (source.metadata.metadata or {}).get(b"geo")
    geom_col = json.loads(geo)["primary_column"] if geo else None
    schema = pa.schema(
        pa.field(f.name, pa.string())
        if f.name == geom_col or pa.types.is_null(f.type)
        else f.remove_metadata()
        for f in source.schema_arrow
    )
    n = 0
    with pa_csv.CSVWriter(str(target), schema) as writer:
        for batch in source.iter_batches(batch_size):
            columns = []
            for f in schema:
                column = batch.column(f.name)
                if f.name == geom_col:
                    wkt = shapely.to_wkt(shapely.from_wkb(column.to_pylist()))
                    column = pa.array(wkt, pa.string())
                columns.append(column.cast(f.type))
            writer.write_batch(pa.RecordBatch.from_arrays(columns, schema=schema))
            n += batch.num_rows
    return n


def _write_shapefile(
    entry: PackageFile, build: Path, target: Path, dataset_md, file_md, org_md
) -> int:
    parquet = tables.parquet_path(build, entry.input_names[0])
    name = target.name.removesuffix(".zip").removesuffix(".shp")
    if file_md is None:
        return write_shapefile_from_parquet(
            parquet, target, name=name, crs=entry.crs, encoding=entry.encoding
        )
    shp_md = dataset_md.calculate_file_dataset_metadata(file_id=file_md.file.id)
    # a column is documented by the product-metadata column of its id (or name)
    column_ids = {c.name.lower(): c.id for c in shp_md.columns} | {
        c.id.lower(): c.id for c in shp_md.columns
    }
    return export.write_documented_shapefile(
        parquet,
        target,
        name=name,
        shp_md=shp_md,
        column_ids=column_ids,
        field_names=esri_field_names,
        system_fields=export._leading_system_fields(
            org_md.esri_system_fields.shapefile
        ),
        crs=entry.crs,
        encoding=entry.encoding,
    )


def _write_fgdb(
    entry: PackageFile, build: Path, target: Path, dataset_md, file_md, org_md
) -> int:
    with tempfile.TemporaryDirectory() as tmp:
        layers = []
        for layer in entry.gdb_layers:
            linear = tables.parquet_path(build, layer.input)
            # a re-curved file declares no geometry type: take the linear one's
            geometry_type = layer_geometry_type(linear)
            path = linear
            arcs = tables.arcs_path(build, layer.input)
            if arcs.exists():
                path = Path(tmp) / f"{layer.layer_name}.parquet"
                stats = recurve_matched_parquet(linear, arcs, path)
                logger.info(
                    f"Re-curved layer {layer.layer_name}: {stats.curved} of "
                    f"{stats.geometries} features curved, {stats.arcs} arcs"
                )
            documentation = None
            if file_md is not None:
                documentation = export._layer_documentation(
                    dataset_md.calculate_layer_dataset_metadata(
                        file_id=file_md.file.id, layer=layer.layer_name
                    ),
                    layer.layer_name,
                    org_md.esri_system_fields,
                    geometry_type is None,
                )
            layers.append(
                ParquetLayer(
                    name=layer.layer_name,
                    path=path,
                    geometry_type=geometry_type,
                    layer_options=export._with_documentation(
                        {**entry.layer_options, **layer.layer_options}, documentation
                    ),
                    crs=entry.crs,
                )
            )
        write_gdb_from_parquet(layers, target)
    return len(layers)


def _zip_file(path: Path, target: Path) -> None:
    target.unlink(missing_ok=True)
    with zipfile.ZipFile(target, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.write(path, path.name)


def write_entry(
    entry: PackageFile,
    dataset: str,
    build: Path,
    package_dir: Path,
    product_path: Path,
    metadata: _Metadata,
) -> Path | None:
    """Write one entry's file into ``dataset``'s folder under ``package_dir``. Returns its
    path (None for a module entry)."""
    dataset_dir = package_dir / dataset
    dataset_dir.mkdir(parents=True, exist_ok=True)
    if entry.module:
        run_module(entry, build, dataset_dir, product_path)
        return None
    assert entry.format and entry.output_filename
    filename = entry.output_filename
    dataset_md = metadata.dataset(dataset)
    file_md = match_file(dataset_md, entry, filename)
    is_attachment = entry.attachment or bool(file_md and file_md.file.is_metadata)
    target = dataset_dir / (ATTACHMENTS if is_attachment else DATASET_FILES) / filename
    target.parent.mkdir(parents=True, exist_ok=True)
    stamped = "" if file_md is None else f", stamped from {file_md.file.id}"
    logger.info(f"Packaging {dataset}/{filename} ({entry.format}{stamped})")

    zipped = entry.zip and entry.format not in (
        PackageFormat.shapefile,
        PackageFormat.fgdb,
    )
    with tempfile.TemporaryDirectory() as tmp:
        # a file to zip is written under its own name, then zipped into the target
        out = Path(tmp) / filename.removesuffix(".zip") if zipped else target
        source = entry.input_names[0]
        match entry.format:
            case PackageFormat.parquet:
                shutil.copy(tables.parquet_path(build, source), out)
            case PackageFormat.copy:
                shutil.copy(build / source, out)
            case PackageFormat.csv:
                _to_csv(tables.parquet_path(build, source), out)
            case PackageFormat.dat:
                assert entry.layout
                layout = fixed_width.load_layout(product_path / entry.layout)
                fixed_width.parquet_to_dat(
                    tables.parquet_path(build, source), layout, out
                )
                if entry.eof_marker:
                    with open(out, "ab") as f:
                        f.write(b"\x1a")
            case PackageFormat.shapefile:
                _write_shapefile(entry, build, out, dataset_md, file_md, metadata.org())
            case PackageFormat.fgdb:
                _write_fgdb(entry, build, out, dataset_md, file_md, metadata.org())
        if zipped:
            _zip_file(out, target)
    return target


def write_dataset_metadata(
    dataset: str, package_dir: Path, metadata: _Metadata
) -> None:
    """A dataset product metadata lists gets its OTI data dictionaries in attachments/
    and its metadata as packaged_metadata.yml."""
    dataset_md = metadata.dataset(dataset)
    if dataset_md is None:
        return
    from dcpy.product_metadata.writers.oti_xlsx import xlsx_writer

    dataset_dir = package_dir / dataset
    for f in dataset_md.files:
        if f.file.type == OTI_DATA_DICTIONARY:
            path = dataset_dir / ATTACHMENTS / f.file.filename
            path.parent.mkdir(parents=True, exist_ok=True)
            logger.info(f"Generating OTI data dictionary {dataset}/{path.name}")
            xlsx_writer.write_xlsx(
                org_md=metadata.org(),
                product=metadata.product,
                dataset=dataset,
                output_path=path,
            )
    dataset_md.write_to_yaml(dataset_dir / PACKAGED_METADATA)


def build_dir(recipe: Recipe) -> Path:
    """The build output folder packaging reads from."""
    assert recipe.version, "Recipe version must be set for packaging"
    if recipe.exports and recipe.exports.output_folder:
        return recipe.exports.output_folder
    return build_config.get_build_output_dir(
        recipe.product, recipe.version, staged=True
    )


def package(
    recipe_lock_path: Path,
    product_path: Path | None = None,
    build_folder: Path | None = None,
) -> Path:
    """Write the recipe's `package` section into the package dir
    ({build root}/package/{dataset}/), from `build_folder` (default: build_dir), then run
    its packaging commands (stage_config builds.package; they see BUILD_DIR / PACKAGE_DIR /
    QA_DIR). Returns the package dir."""
    recipe = plan.recipe_from_yaml(Path(recipe_lock_path))
    assert recipe.package, "No package section in recipe"
    assert recipe.version, "Recipe version must be set for packaging"
    product_path = product_path or Path.cwd()
    build = build_folder or build_dir(recipe)
    package_dir = build_config.get_package_output_dir(recipe.product, recipe.version)
    if package_dir.exists():
        shutil.rmtree(package_dir)
    package_dir.mkdir(parents=True)

    metadata = _Metadata(
        recipe.package.metadata_product or recipe.product, recipe.version
    )
    datasets: list[str] = []
    for entry in recipe.package.files:
        for dataset in entry.datasets:
            write_entry(entry, dataset, build, package_dir, product_path, metadata)
            if dataset not in datasets:
                datasets.append(dataset)
    for dataset in datasets:
        write_dataset_metadata(dataset, package_dir, metadata)

    if build_config.PACKAGE_STAGE_KEY in recipe.stage_config:
        from dcpy.lifecycle.builds.build import run_build_commands

        os.environ.update(
            build_config.stage_dirs_env(recipe.product, recipe.version, build)
        )
        run_build_commands(
            product_path=product_path,
            recipe_lock_path=Path(recipe_lock_path),
            stage_key=build_config.PACKAGE_STAGE_KEY,
        )
    logger.info(f"Packaged {len(datasets)} datasets into {package_dir}")
    return package_dir


def package_stage(
    recipe_lock_path: Path,
    product_path: Path | None = None,
    build_folder: Path | None = None,
) -> Path | None:
    """The build's package stage: the recipe's `package` section, or for a recipe without
    one, the parquet-first `exports.package_from_parquet` packaging (export.package) of
    recipes with stage dirs. None for the rest, whose export is their package."""
    recipe = plan.recipe_from_yaml(Path(recipe_lock_path))
    if recipe.package:
        return package(recipe_lock_path, product_path, build_folder)
    if recipe.exports and build_config.uses_stage_dirs(recipe):
        return export.package(recipe_lock_path, product_path, build_folder)
    logger.info(f"{recipe.product} has no package stage")
    return None
