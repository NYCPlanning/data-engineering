"""The build's package stage, from a recipe's `package` section.

Each entry of `package.files` is one output file, written to the package folder of each
dataset(-variant) it names: ``{package dir}/{dataset}/dataset_files/{filename}``, or
``attachments/`` (the entry's ``attachment``, or a matched product-metadata file with
``is_metadata``). Inputs are the build's parquet (``exports.tables``, in the build
output's ``parquet/``, see dcpy.lifecycle.builds.tables), or for ``copy`` a file the
transform wrote to the build output (or many: a folder, or a glob).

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
``packaged_metadata.yml``, which records where each matched file was written
(``custom.package_files``, see dcpy.lifecycle.package_layout): distribute finds a file by its
``file_id`` there, whatever the entry named it. Anything unmatched is packaged unstamped.
Product metadata is read when the stage runs, with the build's version as the product's
current version (``current_version_<product>``, which versioned filenames use), so a package
carries it as it was at build time.
"""

from __future__ import annotations

import importlib.util
import json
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
    fgdb_field_names,
    write_shapefile_from_parquet,
)
from dcpy.lifecycle import product_metadata
from dcpy.lifecycle.builds import config as build_config
from dcpy.lifecycle.builds import export, plan, tables
from dcpy.lifecycle.builds.models import PackageFile, PackageFormat, Recipe
from dcpy.lifecycle.package_layout import (
    ATTACHMENTS,
    DATASET_FILES,
    PACKAGE_FILES_KEY,
    PACKAGED_METADATA,
)
from dcpy.utils import fixed_width
from dcpy.utils.logging import logger

OTI_DATA_DICTIONARY = "oti_data_dictionary"  # product-metadata file type


class _Metadata:
    """The recipe's product metadata, loaded once, when first asked for. Rendered with the
    build's version, also as the product's current version: the package is of that
    version, and product-metadata filenames carrying the version
    (``nychdb_ctract_{{ current_version_developments }}_csv.zip``) name its files."""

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
                self._org = product_metadata.load(**self.template_vars)
            except Exception as e:
                logger.warning(f"No product metadata ({e}): packaging unstamped")
        return self._org

    @property
    def template_vars(self) -> dict[str, str]:
        if self.version is None:
            return {}
        return {
            "version": self.version,
            f"current_version_{self.product}": self.version,
        }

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


def _rewrite_eol(path: Path, eol: str, chunk: int = 1 << 20) -> None:
    """Replace every LF in a file with ``eol``."""
    if eol == "\n":
        return
    tmp = path.with_name(path.name + ".eol")
    with open(path, "rb") as src, open(tmp, "wb") as dst:
        while block := src.read(chunk):
            dst.write(block.replace(b"\n", eol.encode()))
    tmp.replace(path)


def _srid(crs) -> int:
    """A GeoParquet crs's EPSG code (0 for none)."""
    if not crs:
        return 0
    from pyproj import CRS

    crs = CRS.from_json_dict(crs) if isinstance(crs, dict) else CRS.from_user_input(crs)
    return crs.to_epsg() or 0


def _to_csv(
    parquet: Path,
    target: Path,
    *,
    header: bool = True,
    eol: str = "\n",
    geometry_text: str = "wkt",
    batch_size: int = 10_000,
) -> int:
    """Stream a (Geo)Parquet file to CSV, with its geometry as WKT (or hex EWKB: see
    PackageFile.geometry_text). DuckDB writes it:
    values quoted only when they need it, numbers as DuckDB prints them."""
    import json

    import duckdb
    import pyarrow as pa
    import pyarrow.parquet as pq
    import shapely

    source = pq.ParquetFile(str(parquet))
    geo = (source.metadata.metadata or {}).get(b"geo")
    geom_col = json.loads(geo)["primary_column"] if geo else None
    srid = _srid(json.loads(geo)["columns"][geom_col].get("crs")) if geo else 0
    schema = pa.schema(
        pa.field(f.name, pa.string())
        if f.name == geom_col or pa.types.is_null(f.type)
        else f.remove_metadata()
        for f in source.schema_arrow
    )

    def batches():
        for batch in source.iter_batches(batch_size):
            columns = []
            for f in schema:
                column = batch.column(f.name)
                if f.name == geom_col:
                    geoms = shapely.from_wkb(column.to_pylist())
                    if geometry_text == "ewkb":
                        text = shapely.to_wkb(
                            shapely.set_srid(geoms, srid), hex=True, include_srid=True
                        )
                    else:
                        text = shapely.to_wkt(geoms)
                    column = pa.array(text, pa.string())
                columns.append(column.cast(f.type))
            yield pa.RecordBatch.from_arrays(columns, schema=schema)

    con = duckdb.connect()
    try:
        con.register("csv_rows", pa.RecordBatchReader.from_batches(schema, batches()))
        path = str(target).replace("'", "''")
        con.execute(
            f"COPY (SELECT * FROM csv_rows) TO '{path}' "
            f"(FORMAT CSV, HEADER {'true' if header else 'false'})"
        )
    finally:
        con.close()
    _rewrite_eol(target, eol)
    return source.metadata.num_rows


def _lines_to_dat(parquet: Path, target: Path, eol: str) -> int:
    """A dat without a layout: the input's one text column, a line per row (NULL is an
    empty line)."""
    import pyarrow.parquet as pq

    source = pq.ParquetFile(str(parquet))
    names = source.schema_arrow.names
    if len(names) != 1:
        raise ValueError(
            f"{parquet.name}: a dat without a layout needs one column, not {names}"
        )
    n = 0
    with open(target, "w", newline="") as out:
        for batch in source.iter_batches(10_000):
            for value in batch.column(0).to_pylist():
                out.write(("" if value is None else str(value)) + eol)
                n += 1
    return n


def _write_shapefile(
    entry: PackageFile, build: Path, target: Path, dataset_md, file_md, org_md
) -> int:
    import pyarrow.parquet as pq

    parquet = tables.parquet_path(build, entry.input_names[0])
    name = target.name.removesuffix(".zip").removesuffix(".shp")
    field_names = fgdb_field_names if entry.field_names == "fgdb" else esri_field_names
    schema = pq.read_schema(parquet)
    geom = json.loads(schema.metadata[b"geo"])["primary_column"]
    names = field_names([c for c in schema.names if c != geom])
    if file_md is None:
        return write_shapefile_from_parquet(
            parquet,
            target,
            name=name,
            field_names=names,
            zip_folder=entry.zip_folder,
            crs=entry.crs,
            encoding=entry.encoding,
        )
    shp_md = dataset_md.calculate_file_dataset_metadata(file_id=file_md.file.id)
    # a column is documented by the product-metadata column of its id or name, or
    # failing those, of its shapefile field's name (e.g. SHAPE_Length's Shape_Leng)
    column_ids = {c.name.lower(): c.id for c in shp_md.columns} | {
        c.id.lower(): c.id for c in shp_md.columns
    }
    for column, field in names.items():
        if column.lower() not in column_ids and field.lower() in column_ids:
            column_ids[column.lower()] = column_ids[field.lower()]
    return export.write_documented_shapefile(
        parquet,
        target,
        name=name,
        shp_md=shp_md,
        column_ids=column_ids,
        field_names=field_names,
        system_fields=export._leading_system_fields(
            org_md.esri_system_fields.shapefile
        ),
        zip_folder=entry.zip_folder,
        crs=entry.crs,
        encoding=entry.encoding,
    )


def _layer_documentation(
    entry: PackageFile, layer, dataset: str, file_md, metadata: _Metadata, is_table
) -> str | None:
    """A layer's Esri documentation: from its own product-metadata dataset and file when
    it names one (metadata_dataset, file_id), else the entry's matched file. None when
    there's nothing to stamp it from."""
    if layer.metadata_dataset or layer.file_id:
        dataset_md = metadata.dataset(layer.metadata_dataset or dataset)
        file_id = layer.file_id or entry.file_id
        if dataset_md is None or file_id is None:
            return None
        file_md = dataset_md.get_file_and_overrides(file_id)
    else:
        dataset_md = metadata.dataset(dataset)
    if file_md is None:
        return None
    return export._layer_documentation(
        dataset_md.calculate_layer_dataset_metadata(
            file_id=file_md.file.id, layer=layer.layer_name
        ),
        layer.layer_name,
        metadata.org().esri_system_fields,
        is_table,
    )


def _write_fgdb(
    entry: PackageFile,
    build: Path,
    target: Path,
    dataset: str,
    file_md,
    metadata: _Metadata,
) -> int:
    with tempfile.TemporaryDirectory() as tmp:
        layers = []
        for layer in entry.gdb_layers:
            linear = tables.parquet_path(build, layer.input)
            # a re-curved file declares no geometry type: take the linear one's
            geometry_type = layer.geometry_type or layer_geometry_type(linear)
            path = linear
            arcs = tables.arcs_path(build, layer.input)
            if arcs.exists():
                path = Path(tmp) / f"{layer.layer_name}.parquet"
                stats = recurve_matched_parquet(linear, arcs, path)
                logger.info(
                    f"Re-curved layer {layer.layer_name}: {stats.curved} of "
                    f"{stats.geometries} features curved, {stats.arcs} arcs"
                )
            documentation = _layer_documentation(
                entry, layer, dataset, file_md, metadata, geometry_type is None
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


_GLOB_CHARS = "*?["


def copy_sources(build: Path, pattern: str) -> list[tuple[Path, Path]]:
    """(file, its path in the package) for a folder or glob copy: every file in the
    folder (``pattern`` ending in /), below it; or every file the glob matches (a folder
    it matches, every file in it), below the glob's last folder without wildcards. None
    found raises: an entry names files the build writes."""
    if pattern.endswith("/"):
        base = build / pattern.rstrip("/")
        if not base.is_dir():
            raise FileNotFoundError(f"The build output has no folder {pattern}")
        matches = [base]
    else:
        literal = []
        for part in Path(pattern).parts:
            if any(c in part for c in _GLOB_CHARS):
                break
            literal.append(part)
        base = build.joinpath(*literal)
        matches = sorted(build.glob(pattern))
    files = sorted(
        {
            f
            for m in matches
            for f in ([m] if m.is_file() else m.rglob("*"))
            if f.is_file()
        }
    )
    if not files:
        raise FileNotFoundError(f"No files in the build output match {pattern}")
    return [(f, f.relative_to(base)) for f in files]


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
    if entry.copies_many:
        assert entry.input
        folder = dataset_dir / (ATTACHMENTS if entry.attachment else DATASET_FILES)
        folder = folder / (entry.folder or "")
        sources = copy_sources(build, entry.input)
        logger.info(f"Packaging {dataset}: {len(sources)} files of {entry.input}")
        for source, relative in sources:
            (folder / relative).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy(source, folder / relative)
        return folder
    assert entry.format and entry.output_filename
    filename = entry.output_filename
    dataset_md = metadata.dataset(dataset)
    # a file written into an archive is matched only by its file_id: its own name can be a
    # product-metadata file's that is packaged on its own (e.g. an attachment)
    file_md = (
        None
        if entry.archive and not entry.file_id
        else match_file(dataset_md, entry, filename)
    )
    is_attachment = entry.attachment or bool(file_md and file_md.file.is_metadata)
    folder = dataset_dir / (ATTACHMENTS if is_attachment else DATASET_FILES)
    target = folder / (entry.archive or filename)
    target.parent.mkdir(parents=True, exist_ok=True)
    stamped = "" if file_md is None else f", stamped from {file_md.file.id}"
    into = f" into {entry.archive}" if entry.archive else ""
    logger.info(f"Packaging {dataset}/{filename}{into} ({entry.format}{stamped})")

    zipped = entry.zip and entry.format not in (
        PackageFormat.shapefile,
        PackageFormat.fgdb,
    )
    with tempfile.TemporaryDirectory() as tmp:
        # a file to zip is written under its own name, then zipped into the target
        if zipped:
            out = Path(tmp) / filename.removesuffix(".zip")
        elif entry.archive:
            out = Path(tmp) / filename
        else:
            out = target
        input_name = entry.input_names[0]
        match entry.format:
            case PackageFormat.parquet:
                shutil.copy(tables.parquet_path(build, input_name), out)
            case PackageFormat.copy:
                if (build / input_name).is_dir():
                    raise IsADirectoryError(
                        f"{entry.label}: {input_name} is a folder; write it {input_name}/ to "
                        "copy its files"
                    )
                shutil.copy(build / input_name, out)
            case PackageFormat.csv:
                _to_csv(
                    tables.parquet_path(build, input_name),
                    out,
                    header=entry.header,
                    eol=entry.eol,
                    geometry_text=entry.geometry_text,
                )
            case PackageFormat.dat:
                parquet = tables.parquet_path(build, input_name)
                if entry.layout:
                    layout = fixed_width.load_layout(product_path / entry.layout)
                    fixed_width.parquet_to_dat(
                        parquet, layout, out, line_ending=entry.eol
                    )
                else:
                    _lines_to_dat(parquet, out, entry.eol)
                if entry.eof_marker:
                    with open(out, "ab") as f:
                        f.write(b"\x1a")
            case PackageFormat.shapefile:
                _write_shapefile(entry, build, out, dataset_md, file_md, metadata.org())
            case PackageFormat.fgdb:
                _write_fgdb(entry, build, out, dataset, file_md, metadata)
        if zipped:
            _zip_file(out, target)
        elif entry.archive:
            with zipfile.ZipFile(target, "a", zipfile.ZIP_DEFLATED) as zf:
                zf.write(out, out.name)
    return target


def matched_path(
    entry: PackageFile, dataset: str, metadata: _Metadata
) -> tuple[str, str] | None:
    """(file_id, path in the dataset's package) of the product-metadata file an entry
    wrote in ``dataset``, for distribute to find it by; None for an entry matching none,
    or one whose file is inside an archive."""
    if entry.archive or not entry.output_filename:
        return None
    file_md = match_file(metadata.dataset(dataset), entry, entry.output_filename)
    if file_md is None:
        return None
    is_attachment = entry.attachment or bool(file_md.file.is_metadata)
    folder = ATTACHMENTS if is_attachment else DATASET_FILES
    return file_md.file.id, f"{folder}/{entry.output_filename}"


def write_dataset_metadata(
    dataset: str,
    package_dir: Path,
    metadata: _Metadata,
    paths: dict[str, str] | None = None,
) -> None:
    """A dataset product metadata lists gets its OTI data dictionaries in attachments/
    and its metadata as packaged_metadata.yml, with ``paths`` ({file_id: path} of the
    files the package stage matched, and the data dictionaries) as
    ``custom.package_files``."""
    dataset_md = metadata.dataset(dataset)
    if dataset_md is None:
        return
    paths = dict(paths or {})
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
            paths[f.file.id] = f"{ATTACHMENTS}/{f.file.filename}"
    dataset_md.model_copy(
        update={"custom": {**dataset_md.custom, PACKAGE_FILES_KEY: paths}}
    ).write_to_yaml(dataset_dir / PACKAGED_METADATA)


def stamped_layers(recipe: Recipe, package_dir: Path) -> list[tuple[Path, str]]:
    """(packaged FGDB, layer) for every layer the package section stamps with Esri
    documentation: the layers QA checks against their fields (qa.gdb_metadata_drift)."""
    if not recipe.package:
        return []
    metadata = _Metadata(
        recipe.package.metadata_product or recipe.product, recipe.version
    )
    stamped = []
    for entry in recipe.package.files:
        if entry.format != PackageFormat.fgdb or not entry.output_filename:
            continue
        for dataset in entry.datasets:
            file_md = match_file(
                metadata.dataset(dataset), entry, entry.output_filename
            )
            folder = ATTACHMENTS if entry.attachment else DATASET_FILES
            path = package_dir / dataset / folder / entry.output_filename
            for layer in entry.gdb_layers:
                if layer.metadata_dataset or layer.file_id:
                    md = metadata.dataset(layer.metadata_dataset or dataset)
                    if md is None or not (layer.file_id or entry.file_id):
                        continue
                elif file_md is None:
                    continue
                stamped.append((path, layer.layer_name))
    return stamped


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
    # {dataset: {file_id: path}}: where each matched product-metadata file was written
    paths: dict[str, dict[str, str]] = {}
    for entry in recipe.package.files:
        for dataset in entry.datasets:
            write_entry(entry, dataset, build, package_dir, product_path, metadata)
            dataset_paths = paths.setdefault(dataset, {})
            matched = matched_path(entry, dataset, metadata)
            if matched:
                file_id, path = matched
                if dataset_paths.get(file_id, path) != path:
                    raise ValueError(
                        f"{dataset}: two entries match product-metadata file "
                        f"{file_id} ({dataset_paths[file_id]}, {path})"
                    )
                dataset_paths[file_id] = path
    for dataset, dataset_paths in paths.items():
        write_dataset_metadata(dataset, package_dir, metadata, dataset_paths)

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
    logger.info(f"Packaged {len(paths)} datasets into {package_dir}")
    return package_dir


def package_stage(
    recipe_lock_path: Path,
    product_path: Path | None = None,
    build_folder: Path | None = None,
) -> Path | None:
    """The build's package stage: the recipe's `package` section. None for a recipe
    without one, whose export is its package."""
    recipe = plan.recipe_from_yaml(Path(recipe_lock_path))
    if recipe.package:
        return package(recipe_lock_path, product_path, build_folder)
    logger.info(f"{recipe.product} has no package stage")
    return None
