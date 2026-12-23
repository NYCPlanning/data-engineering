import json
import os
import shutil
import subprocess
import tempfile
from collections import defaultdict
from collections.abc import Callable
from pathlib import Path
from typing import Literal

import typer

from dcpy.geospatial import esri_metadata
from dcpy.geospatial.shapefile_write import (
    write_shapefile_from_parquet,
)
from dcpy.lifecycle.builds import config as build_config
from dcpy.lifecycle.builds import engine as build_engine
from dcpy.lifecycle.builds import plan, tables
from dcpy.lifecycle.builds.build import report_size
from dcpy.lifecycle.builds.models import (
    LAYERED_EXPORT_FORMATS,
    ExportDataset,
    ExportFormat,
)
from dcpy.product_metadata.models.metadata.org import (
    EsriSystemField,
    EsriSystemFields,
)
from dcpy.utils import datastores
from dcpy.utils.engines import Engine
from dcpy.utils.logging import logger


def export_dataset(
    table_name: str,
    file_path: Path,
    format: ExportFormat,
    engine: Engine,
    *,
    header: bool = True,
    line_endings: Literal["lf", "crlf"] = "lf",
    order_by: str | None = None,
    **kwargs,  # this is a little sloppy - but need to ignore other custom things like 'formatting'
) -> None:
    """Export a table from the build's engine in the specified format.

    order_by: optional SQL ORDER BY clause (without the keywords) for the row order of a
    csv, dat or parquet file. Without it, rows come out in whatever order the engine
    scans the table, which isn't guaranteed to be the same from one build to the next.
    """
    logger.info(f"Exporting table {table_name} to {file_path} in format {format}")
    if file_path.exists():
        file_path.unlink()
    query = (
        f"SELECT * FROM {engine.relation(table_name)} ORDER BY {order_by}"
        if order_by
        else None
    )
    match format:
        case ExportFormat.csv:
            engine.export_to_csv(
                table_name, file_path, query=query, include_header=header
            )
        case ExportFormat.dat:
            engine.export_to_csv(
                table_name, file_path, query=query, include_header=False
            )
            line_endings = "crlf"
        case ExportFormat.parquet:
            engine.export_to_parquet(table_name, file_path, query=query)
        case (
            ExportFormat.shapefile
            | ExportFormat.gdb
            | ExportFormat.geopackage
            | ExportFormat.geoparquet
        ):
            if order_by:
                raise ValueError(f"order_by isn't supported for {format} exports")
            export_geodataset(
                table_name=table_name,
                file_path=file_path,
                format=format,
                engine=engine,
                **kwargs,
            )
        case _:
            raise NotImplementedError(
                f"Export of dataset format {format} not implemented yet"
            )

    if line_endings == "crlf":
        with open(file_path, "rb") as f_in:
            content = f_in.read().replace(b"\n", b"\r\n")
        with open(file_path, "wb") as f:
            f.write(content)


def export_geodataset(
    table_name: str,
    file_path: Path,
    format: ExportFormat,
    engine: Engine,
    *,
    geom_column: str = "geom",
    geometry_type: str | None = None,  # "points" | "polygons" | "lines" | None
    layer: str | None = None,
    keep_integer_types: bool = False,
    geometry_name: str | None = None,
) -> None:
    """Export a geospatial table as a zipped shapefile or FGDB, a GeoPackage, or
    GeoParquet.

    keep_integer_types: write whole-number columns as integer fields of the column's
    width, even when they have NULLs (default: such columns come out as decimals).
    geometry_name: name of the FGDB geometry column (default: GDAL's SHAPE).
    """
    logger.info(
        f"Exporting geospatial table {table_name} to {file_path} in format {format}"
    )
    gdf = _read_filtered_gdf(
        table_name, engine, geom_column, geometry_type, keep_integer_types
    )

    if format == ExportFormat.geopackage:
        datastores.write_gpkg([(layer or table_name, gdf)], file_path)
        return
    if format == ExportFormat.geoparquet:
        datastores.write_geoparquet(gdf, table_name, file_path)
        return
    with tempfile.TemporaryDirectory() as tmp_str:
        tmp_dir = Path(tmp_str)
        if format == ExportFormat.shapefile:
            datastores.write_shapefile_zip(gdf, table_name, file_path, tmp_dir)
        elif format == ExportFormat.gdb:
            layer_name = layer or table_name
            datastores.write_gdb_zip(
                [(layer_name, gdf)],
                file_path,
                tmp_dir,
                layer_options=(
                    {layer_name: {"GEOMETRY_NAME": geometry_name}}
                    if geometry_name
                    else None
                ),
            )


def _read_filtered_gdf(
    table_name: str,
    engine: Engine,
    geom_column: str = "geom",
    geometry_type: str | None = None,
    keep_integer_types: bool = False,
):
    gdf = engine.read_table_gdf(table_name, geom_column=geom_column)
    if keep_integer_types:
        gdf = datastores.apply_integer_dtypes(
            gdf, engine.get_integer_column_dtypes(table_name)
        )
    return datastores.filter_geometry_type(gdf, geometry_type, table_name)


def _zip_outputs(
    output_folder: Path, zip_name: str, exclude: tuple[str, ...] = ()
) -> None:
    # Resolve to absolute first: the zip subprocess below runs with cwd=output_folder,
    # so a relative zip_path (output_folder is often just "output", per recipe.yml)
    # would get re-resolved against that cwd by the zip command itself, landing at
    # output_folder/output_folder/zip_name.zip instead of output_folder/zip_name.zip.
    zip_path = (output_folder / f"{zip_name}.zip").resolve()
    # Zip from within output_folder so entries are relative (e.g. "dataset_files/..."),
    # not an absolute path chain -- and exclude the duckdb file itself, which can live
    # alongside these artifacts (see build_config.get_duckdb_path) but isn't a
    # deliverable.
    subprocess.call(
        [
            "zip",
            "-r",
            str(zip_path),
            ".",
            "-x",
            "*.duckdb",
            *exclude,
        ],
        cwd=output_folder,
    )
    logger.info(f"Zipped export folder to {zip_path}")


def _copy_build_artifacts(recipe_lock_path: Path, output_folder: Path) -> None:
    """Copy the build's artifacts (source_data_versions.csv into attachments/, build
    metadata, the dbt target as diagnostics/dbt.zip) next to the deliverables."""
    # Ensure attachments folder exists for source_data_versions.csv
    attachments_folder = output_folder / "attachments"
    attachments_folder.mkdir(parents=True, exist_ok=True)

    for filename in plan.ARTIFACTS:
        source_path = Path(recipe_lock_path).parent / filename
        if not source_path.exists():
            logger.warning(f"Expected build artifact {source_path} does not exist")
            continue
        # Put source_data_versions.csv in attachments folder, others in root
        dest_path = (
            attachments_folder / filename
            if filename == "source_data_versions.csv"
            else output_folder / filename
        )
        # When the lock file lives in the build output dir, the artifact's already there
        if source_path.resolve() != dest_path.resolve():
            shutil.copy(source_path, dest_path)

    # Copy artifact directories from recipe_lock_path parent (build output directory)
    # Skip dataset_files since it's being generated by export
    for dirname in build_config.BUILD_ARTIFACT_DIRS:
        if dirname == "dataset_files":
            continue  # Skip dataset_files - it's generated by export, not copied
        source_dir = Path(recipe_lock_path).parent / dirname
        # dbt's target, when the build points it elsewhere (DBT_TARGET_PATH)
        if dirname == "target" and os.environ.get("DBT_TARGET_PATH"):
            source_dir = Path(os.environ["DBT_TARGET_PATH"])
        if source_dir.is_dir():
            # Special handling for target directory - zip to diagnostics/dbt.zip
            if dirname == "target":
                diagnostics_dir = output_folder / "diagnostics"
                diagnostics_dir.mkdir(parents=True, exist_ok=True)
                zip_path = diagnostics_dir / "dbt"
                shutil.make_archive(str(zip_path), "zip", source_dir)
                logger.info("Zipped dbt target directory to diagnostics/dbt.zip")
            else:
                dest_dir = output_folder / dirname
                # When the lock file lives in the build output dir, it's already there
                if source_dir.resolve() != dest_dir.resolve():
                    if dest_dir.exists():
                        shutil.rmtree(dest_dir)
                    shutil.copytree(source_dir, dest_dir)
                    logger.info(
                        f"Copied artifact directory {dirname} from build output"
                    )
        else:
            logger.debug(f"Artifact directory {dirname} does not exist in build output")


def export(recipe_lock_path: Path, engine: Engine | None = None) -> Path | None:
    """Export the recipe's datasets and tables from the build's engine (by default the
    one dcpy.lifecycle.builds.engine resolves for the recipe)."""
    recipe = plan.recipe_from_yaml(Path(recipe_lock_path))

    if not recipe.exports:
        logger.info("No exports defined in recipe, skipping export step")
        return None

    if engine is None:
        engine = build_engine.for_recipe(recipe)
    logger.info(
        f"Exporting build outputs for {recipe.name} from schema {engine.schema}"
    )

    if recipe.exports and recipe.exports.output_folder:
        output_folder = recipe.exports.output_folder
    else:
        if not recipe.version:
            raise ValueError("Recipe version must be set for export")
        output_folder = build_config.get_build_output_dir(
            recipe.product, recipe.version, build_config.uses_stage_dirs(recipe)
        )

    output_folder.mkdir(parents=True, exist_ok=True)
    # Only clean the dataset_files folder (where exports will go)
    # This preserves attachments and other build artifacts created before export
    dataset_files_folder = output_folder / "dataset_files"
    if dataset_files_folder.exists():
        shutil.rmtree(dataset_files_folder)
    dataset_files_folder.mkdir(parents=True)
    _copy_build_artifacts(Path(recipe_lock_path), output_folder)

    # GDB and GeoPackage entries are grouped by output filename so multiple tables can
    # share one file. All other formats are written one entry at a time.
    layered_groups: defaultdict[tuple[ExportFormat, str], list[ExportDataset]] = (
        defaultdict(list)
    )

    for output in recipe.exports.datasets:
        filename = str(output.output_path)
        (dataset_files_folder / filename).parent.mkdir(parents=True, exist_ok=True)
        if output.format in LAYERED_EXPORT_FORMATS:
            # Grouped below
            layered_groups[(output.format, filename)].append(output)
        else:
            export_dataset(
                table_name=output.name,
                file_path=dataset_files_folder / filename,
                engine=engine,
                format=output.format,
                **output.custom or {},
            )

    for (format, filename), entries in layered_groups.items():
        layers = []
        allow_empty: set[str] = set()
        geometry_names: dict[str, dict[str, str]] = {}
        for output in entries:
            custom = output.custom or {}
            layer_name = output.layer_name
            logger.info(
                f"Reading table '{output.name}' as layer '{layer_name}' for {filename}"
            )
            if custom.get("spatial", True):
                gdf = _read_filtered_gdf(
                    output.name,
                    engine,
                    geom_column=custom.get("geom_column", "geom"),
                    geometry_type=custom.get("geometry_type"),
                    keep_integer_types=custom.get("keep_integer_types", False),
                )
            elif "geometry_type" in custom:
                raise ValueError(
                    f"'{output.name}' sets both spatial: false and geometry_type"
                )
            else:
                gdf = engine.read_table_df(output.name)
            layers.append((layer_name, gdf))
            if custom.get("geometry_name"):
                geometry_names[layer_name] = {"GEOMETRY_NAME": custom["geometry_name"]}
            if custom.get("allow_empty"):
                allow_empty.add(layer_name)
        if format == ExportFormat.geopackage:
            datastores.write_gpkg(layers, dataset_files_folder / filename, allow_empty)
        else:
            with tempfile.TemporaryDirectory() as tmp_str:
                datastores.write_gdb_zip(
                    layers,
                    dataset_files_folder / filename,
                    Path(tmp_str),
                    allow_empty,
                    layer_options=geometry_names or None,
                )

    # exports.tables: the package stage's parquet, in the build output's parquet/
    if recipe.exports.tables:
        tables.export_tables(recipe.exports, output_folder, engine)

    if recipe.exports.zip_name:
        # the parquet is the package stage's input, not a deliverable
        exclude = (f"{tables.PARQUET_DIR}/*",) if recipe.exports.tables else ()
        _zip_outputs(output_folder, recipe.exports.zip_name, exclude)

    return output_folder


def _with_documentation(
    layer_options: dict[str, str], documentation: str | None
) -> dict[str, str]:
    if documentation is None:
        return layer_options
    return {**layer_options, "DOCUMENTATION": documentation}


def _leading_system_fields(fields: list[EsriSystemField]) -> list[EsriSystemField]:
    """The Esri system fields documented ahead of a layer's columns (OBJECTID/FID,
    Shape). The trailing ones (Shape_Length, Shape_Area) are left out: a layer that has
    those fields documents them as product-metadata columns, and a layer without them
    (points, lines, tables) mustn't list them."""
    return [f for f in fields if f.position == "leading"]


def _layer_documentation(
    dataset_md, layer: str, system_fields: EsriSystemFields, is_table: bool
) -> str:
    fields = system_fields.table if is_table else system_fields.feature_class
    return esri_metadata.metadata_xml(
        esri_metadata.build_layer_metadata(
            dataset_md,
            layer,
            "fgdb_data_type",
            system_fields=_leading_system_fields(fields),
            is_table=is_table,
        )
    )


def write_documented_shapefile(
    parquet: Path,
    target: Path,
    *,
    name: str,
    shp_md,
    column_ids: dict[str, str],
    field_names: Callable[[list[str]], dict[str, str]],
    system_fields: list[EsriSystemField],
    zip_folder: str | None = None,
    crs: str | None = None,
    encoding: Literal["ascii", "utf-8"] = "ascii",
) -> int:
    """Write a GeoParquet as zipped shapefile ``name`` with its Esri metadata
    (``<name>.shp.xml``) from product metadata ``shp_md`` (the shapefile file's dataset
    metadata). Returns the feature count.

    ``field_names`` names the fields from the parquet's columns. ``column_ids`` maps a
    lowercased column name to its product-metadata column id: a column whose id
    ``shp_md`` doesn't list is dropped, one with no id is written undocumented. The
    .shp.xml documents the fields written, named, ordered and typed as written (the Esri
    type ArcGIS reads each DBF field as, not the column's declared data_type)."""
    import pyarrow.parquet as pq

    filename = target.name
    shp_columns = {c.id: c for c in shp_md.columns}
    parquet_file = pq.ParquetFile(str(parquet))
    geo = (parquet_file.metadata.metadata or {})[b"geo"]
    geom_col = json.loads(geo)["primary_column"]
    columns = [f.name for f in parquet_file.schema_arrow if f.name != geom_col]
    names: dict[str, str] = {}
    md_columns = []
    for column, field_name in field_names(columns).items():
        column_id = column_ids.get(column.lower())
        if column_id is None:
            logger.warning(f"{filename}: field {column} has no product-metadata column")
        elif column_id not in shp_columns:
            logger.info(f"{filename}: {column} omitted by product-metadata")
            continue
        else:
            md_name = shp_columns[column_id].name
            if md_name.lower() != field_name.lower():
                logger.info(
                    f"{filename}: field {field_name} (from {column}); "
                    f"product-metadata names it {md_name}"
                )
            md_columns.append(
                shp_columns[column_id].model_copy(update={"name": field_name})
            )
        names[column] = field_name

    layer_md = shp_md.model_copy(update={"columns": md_columns})

    def xml(field_types: dict[str, str]) -> str:
        return esri_metadata.metadata_xml(
            esri_metadata.build_layer_metadata(
                layer_md,
                f"{name}.shp",
                "shp_data_type",
                field_types,
                system_fields=system_fields,
            )
        )

    return write_shapefile_from_parquet(
        parquet,
        target,
        name=name,
        field_names=names,
        zip_folder=zip_folder,
        metadata_xml=xml,
        crs=crs,
        encoding=encoding,
    )


def zip_groups(recipe_lock_path: Path, root: Path) -> list[Path]:
    """Replace each recipe group marked `zip: true` under root/dataset_files with
    <group>.zip (members relative to the group folder). Run on a copy being uploaded."""
    recipe = plan.recipe_from_yaml(Path(recipe_lock_path))
    assert recipe.exports, "No exports defined in recipe"
    zipped = []
    for group, options in recipe.exports.groups.items():
        folder = Path(root) / "dataset_files" / group
        if not options.zip or not folder.is_dir():
            continue
        zip_path = shutil.make_archive(str(folder), "zip", folder)
        shutil.rmtree(folder)
        zipped.append(Path(zip_path))
        logger.info(f"Zipped group {group} to {zip_path}")
    return zipped


app = typer.Typer(add_completion=False)


@app.command("export")
def _export(
    recipe_lock_path: Path = typer.Option(
        None,
        "--recipe-path",
        "-r",
        help="Path of recipe lock file to use",
    ),
):
    recipe_lock_path = recipe_lock_path or (
        Path(plan.DEFAULT_RECIPE).parent / "recipe.lock.yml"
    )
    try:
        output_path = export(recipe_lock_path)
    finally:
        report_size(recipe_lock_path, "after export")
    if output_path:
        typer.echo(f"Export completed: {output_path}")


@app.command("package")
def _package(
    recipe_lock_path: Path = typer.Option(
        None,
        "--recipe-path",
        "-r",
        help="Path of recipe lock file to use",
    ),
):
    """The build's package stage: the recipe's `package` section."""
    from dcpy.lifecycle.builds import packaging

    recipe_lock_path = recipe_lock_path or (
        Path(plan.DEFAULT_RECIPE).parent / "recipe.lock.yml"
    )
    typer.echo(f"Packaged: {packaging.package_stage(recipe_lock_path)}")


@app.command("zip-groups")
def _zip_groups(
    root: Path = typer.Argument(
        ..., help="Folder holding dataset_files/ (e.g. an upload staging dir)"
    ),
    recipe_lock_path: Path = typer.Option(
        None,
        "--recipe-path",
        "-r",
        help="Path of recipe lock file to use",
    ),
):
    """Zip the dataset_files groups the recipe marks `zip: true`."""
    recipe_lock_path = recipe_lock_path or (
        Path(plan.DEFAULT_RECIPE).parent / "recipe.lock.yml"
    )
    for path in zip_groups(recipe_lock_path, root):
        typer.echo(f"Zipped: {path}")
