import json
import os
import shutil
import subprocess
import tempfile
from collections import defaultdict
from collections.abc import Callable
from functools import partial
from pathlib import Path
from typing import Literal, cast

import typer

from dcpy.geospatial import esri_metadata
from dcpy.geospatial.curves.match import ARC_COLUMNS, recurve_matched_parquet
from dcpy.geospatial.gdb.write import (
    ParquetLayer,
    layer_geometry_type,
    write_gdb_from_parquet,
)
from dcpy.geospatial.shapefile_write import (
    fgdb_field_names,
    write_shapefile_from_parquet,
)
from dcpy.lifecycle import product_metadata
from dcpy.lifecycle.builds import config as build_config
from dcpy.lifecycle.builds import engine as build_engine
from dcpy.lifecycle.builds import plan, tables
from dcpy.lifecycle.builds.build import report_size
from dcpy.lifecycle.builds.models import (
    LAYERED_EXPORT_FORMATS,
    BuildExports,
    ExportDataset,
    ExportFormat,
)
from dcpy.product_metadata.models.metadata.org import (
    EsriSystemField,
    EsriSystemFields,
)
from dcpy.utils import datastores, fixed_width, postgres
from dcpy.utils import duckdb as duckdb_utils
from dcpy.utils.engines import Engine
from dcpy.utils.logging import logger


def export_dataset_from_postgres(
    table_name: str,
    file_path: Path,
    format: ExportFormat,
    pg_client: postgres.PostgresClient,
    *,
    header: bool = True,
    line_endings: Literal["lf", "crlf"] = "lf",
    **kwargs,  # this is a little sloppy - but need to ignore other custom things like 'formatting'
) -> None:
    """Export a table from postgres in the specified format."""
    logger.info(f"Exporting table {table_name} to {file_path} in format {format}")
    if file_path.exists():
        file_path.unlink()
    match format:
        case ExportFormat.csv:
            pg_client.export_to_csv(
                table_name=table_name,
                output_path=file_path,
                include_header=header,
            )
        case ExportFormat.dat:
            pg_client.export_to_csv(
                table_name=table_name,
                output_path=file_path,
                include_header=False,
            )

            line_endings = "crlf"
        case ExportFormat.parquet:
            df = pg_client.read_table_df(table_name)
            # Convert geometry columns (WKBElement) to WKT strings for parquet compatibility
            from geoalchemy2.elements import WKBElement

            for col in df.columns:
                if len(df) > 0 and isinstance(df[col].iloc[0], WKBElement):
                    # Convert WKBElement to WKT string
                    df[col] = df[col].apply(lambda x: x.desc if x is not None else None)
            df.to_parquet(file_path, index=False)
        case (
            ExportFormat.shapefile
            | ExportFormat.gdb
            | ExportFormat.geopackage
            | ExportFormat.geoparquet
        ):
            export_geodataset_from_postgres(
                table_name=table_name,
                file_path=file_path,
                format=format,
                pg_client=pg_client,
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


def export_dataset_from_duckdb(
    table_name: str,
    file_path: Path,
    format: ExportFormat,
    duckdb_client: duckdb_utils.DuckDBClient,
    *,
    header: bool = True,
    line_endings: Literal["lf", "crlf"] = "lf",
    order_by: str | None = None,
    **kwargs,  # ignore other custom things like 'formatting', matching the postgres path
) -> None:
    """Export a table from DuckDB in the specified format.

    order_by: optional SQL ORDER BY clause (without the keywords) for the row order of a
    csv, dat or parquet file. Without it, rows come out in whatever order DuckDB scans
    the table, which isn't guaranteed to be the same from one build to the next.
    """
    logger.info(
        f"Exporting table {table_name} from DuckDB to {file_path} in format {format}"
    )
    if file_path.exists():
        file_path.unlink()
    query = (
        f"SELECT * FROM {duckdb_client.schema}.{table_name} ORDER BY {order_by}"
        if order_by
        else None
    )
    match format:
        case ExportFormat.csv:
            duckdb_client.export_to_csv(
                table_name=table_name,
                output_path=file_path,
                query=query,
                include_header=header,
            )
        case ExportFormat.dat:
            duckdb_client.export_to_csv(
                table_name=table_name,
                output_path=file_path,
                query=query,
                include_header=False,
            )
            line_endings = "crlf"
        case ExportFormat.parquet:
            duckdb_client.export_to_parquet(
                table_name=table_name, output_path=file_path, query=query
            )
        case (
            ExportFormat.shapefile
            | ExportFormat.gdb
            | ExportFormat.geopackage
            | ExportFormat.geoparquet
        ):
            if order_by:
                raise ValueError(f"order_by isn't supported for {format} exports")
            duckdb_utils.export_geodataset_from_duckdb(
                table_name=table_name,
                file_path=file_path,
                format=format,
                duckdb_client=duckdb_client,
                **kwargs,
            )
        case _:
            raise NotImplementedError(
                f"Export of dataset format {format} from DuckDB not implemented yet"
            )

    if line_endings == "crlf":
        with open(file_path, "rb") as f_in:
            content = f_in.read().replace(b"\n", b"\r\n")
        with open(file_path, "wb") as f:
            f.write(content)


def export_geodataset_from_postgres(
    table_name: str,
    file_path: Path,
    format: ExportFormat,
    pg_client: postgres.PostgresClient,
    *,
    geom_column: str = "geom",
    geometry_type: str | None = None,  # "points" | "polygons" | None (no filter)
    layer: str | None = None,
    keep_integer_types: bool = False,
    geometry_name: str | None = None,
) -> None:
    """Export a geospatial table from postgres as a zipped shapefile or FGDB, a
    GeoPackage, or GeoParquet.

    keep_integer_types: write whole-number columns as integer fields of the column's
    width, even when they have NULLs (default: such columns come out as decimals).
    geometry_name: name of the FGDB geometry column (default: GDAL's SHAPE).
    """
    logger.info(
        f"Exporting geospatial table {table_name} to {file_path} in format {format}"
    )
    gdf = _read_filtered_gdf(
        table_name, pg_client, geom_column, geometry_type, keep_integer_types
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
    client: postgres.PostgresClient | duckdb_utils.DuckDBClient,
    geom_column: str = "geom",
    geometry_type: str | None = None,
    keep_integer_types: bool = False,
):
    gdf = client.read_table_gdf(table_name, geom_column=geom_column)
    if keep_integer_types:
        gdf = datastores.apply_integer_dtypes(
            gdf, client.get_integer_column_dtypes(table_name)
        )
    return datastores.filter_geometry_type(gdf, geometry_type, table_name)


# raw exported data (e.g. parquet layers); dataset_files holds only what's delivered
LAYERS_DIR = "raw_exports"
LAYER_MANIFEST = "manifest.json"


def _layers_folder(output_folder: Path, filename: str) -> Path:
    """e.g. raw_exports/district_gdb/v26C_Districts/ for district_gdb/v26C_Districts.gdb.zip"""
    target = Path(filename)
    return (
        output_folder
        / LAYERS_DIR
        / target.parent
        / target.name.removesuffix(".zip").removesuffix(".gdb")
    )


def _export_arcs(
    relations: str | list[str],
    path: Path,
    duckdb_client: duckdb_utils.DuckDBClient | None,
) -> None:
    """Write the arcs a layer is re-curved from (columns x0, y0, x1, y1, x2, y2: start,
    interior and end control points) from one or more relations to ``path``."""
    if duckdb_client is None:
        raise NotImplementedError("custom.arcs is only supported for DuckDB builds")
    relations = [relations] if isinstance(relations, str) else relations
    columns = ", ".join(f"{c}::DOUBLE AS {c}" for c in ARC_COLUMNS)
    query = " UNION ALL ".join(
        f"SELECT {columns} FROM {duckdb_client.schema}.{r}" for r in relations
    )
    duckdb_client.export_to_parquet(table_name=path.stem, output_path=path, query=query)


def _write_parquet_layers(
    filename: str,
    layers: list[tuple[str, "object"]],
    allow_empty: set[str],
    layer_options: dict[str, dict[str, str]],
    output_folder: Path,
    crs: str | None,
    arcs: dict[str, str] | None = None,
) -> dict:
    """Write each layer of one layered export to <output>/raw_exports/<filename>/<layer>.parquet
    and return its manifest entry. Same rules as datastores._write_layers: one geometry
    type per layer, and an empty layer is an error unless allowed. ``arcs`` maps a layer
    to its arcs parquet (relative to the output folder), for `package` to re-curve it."""
    import geopandas as gpd

    folder = _layers_folder(output_folder, filename)
    folder.mkdir(parents=True, exist_ok=True)
    entries = []
    for layer_name, frame in layers:
        geometry_type = None
        if frame.empty and layer_name not in allow_empty:  # type: ignore[attr-defined]
            raise ValueError(f"No rows to export for layer '{layer_name}'")
        if isinstance(frame, gpd.GeoDataFrame):
            if frame.empty:
                geometry_type = "MultiPolygon"  # nothing to infer from
            else:
                frame = datastores._normalize_to_single_geom_type(frame, layer_name)
            if frame.crs is None and crs:
                frame = frame.set_crs(crs)
        path = folder / f"{layer_name}.parquet"
        frame.to_parquet(path)  # type: ignore[attr-defined]
        entries.append(
            {
                "name": layer_name,
                "path": str(path.relative_to(output_folder)),
                "geometry_type": geometry_type,
                "layer_options": layer_options.get(layer_name, {}),
                "arcs": (arcs or {}).get(layer_name),
            }
        )
    return {"filename": filename, "format": "gdb", "layers": entries}


def _export_dat_source(
    output: ExportDataset,
    filename: str,
    duckdb_client: duckdb_utils.DuckDBClient,
    output_folder: Path,
) -> dict:
    """Export a fixed-width entry's unformatted rows to raw_exports/<group>/<file>.parquet
    and return its manifest entry.

    custom: layout (the column layout CSV, relative to the product directory),
    layout_source (the unformatted model; default: the entry's name), where / order_by
    (optional SQL for the rows and their order in the file; the order defaults to every
    column in turn, so the file is deterministic), eof_marker (true to end the file
    with a DOS end-of-file byte, 0x1A, after the last line).
    """
    custom = output.custom or {}
    source = custom.get("layout_source", output.name)
    query = f"SELECT * FROM {duckdb_client.schema}.{source}"
    if custom.get("where"):
        query += f" WHERE {custom['where']}"
    # Row order in the file: order_by if given, else every column in order, so the file
    # is the same on every build (an unordered query's order isn't)
    query += f" ORDER BY {custom.get('order_by') or 'ALL'}"
    target = Path(filename)
    parquet = output_folder / LAYERS_DIR / target.parent / f"{target.stem}.parquet"
    parquet.parent.mkdir(parents=True, exist_ok=True)
    duckdb_client.export_to_parquet(table_name=source, output_path=parquet, query=query)
    return {
        "filename": filename,
        "format": "dat",
        "path": str(parquet.relative_to(output_folder)),
        "layout": custom["layout"],
        "eof_marker": bool(custom.get("eof_marker", False)),
    }


def _copy_entry(filename: str) -> dict:
    return {"filename": filename, "format": "copy", "path": f"{LAYERS_DIR}/{filename}"}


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
    # deliverable, and the intermediate parquet layers.
    subprocess.call(
        [
            "zip",
            "-r",
            str(zip_path),
            ".",
            "-x",
            "*.duckdb",
            f"{LAYERS_DIR}/*",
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


def export(
    recipe_lock_path: Path,
    pg_client: postgres.PostgresClient | None = None,
    duckdb_client: duckdb_utils.DuckDBClient | None = None,
) -> Path | None:
    recipe = plan.recipe_from_yaml(Path(recipe_lock_path))

    if not recipe.exports:
        logger.info("No exports defined in recipe, skipping export step")
        return None

    # A recipe's export backend follows where its input datasets actually landed. The
    # build's engine comes from the engine registry; the per-format exports below are
    # still written against the concrete clients, hence the casts.
    if build_engine.is_duckdb(recipe):
        duckdb_client = duckdb_client or cast(
            duckdb_utils.DuckDBClient, build_engine.for_recipe(recipe)
        )
        logger.info(
            f"Exporting build outputs for {recipe.name} from DuckDB schema {duckdb_client.schema}"
        )
    else:
        pg_client = pg_client or cast(
            postgres.PostgresClient, build_engine.for_recipe(recipe)
        )
        logger.info(
            f"Exporting build outputs for {recipe.name} from schema {pg_client.schema}"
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
    from_parquet = recipe.exports.package_from_parquet
    manifest: list[dict] = []
    if from_parquet:
        # Parquet-first: export only writes raw_exports/ in the build dir; `package`
        # assembles the deliverables (dataset_files, attachments, zip) in the package dir
        dataset_files_folder = output_folder / LAYERS_DIR
        if dataset_files_folder.exists():
            shutil.rmtree(dataset_files_folder)
        dataset_files_folder.mkdir(parents=True)
    else:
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
        custom = output.custom or {}
        if output.format in LAYERED_EXPORT_FORMATS:
            # Grouped below, regardless of backend.
            layered_groups[(output.format, filename)].append(output)
        elif (
            from_parquet
            and output.format == ExportFormat.dat
            and custom.get("layout")
            and duckdb_client is not None
        ):
            # parquet-first fixed-width: export the unformatted rows; `package` formats
            # them with the layout (dcpy.utils.fixed_width), not the database
            manifest.append(
                _export_dat_source(output, filename, duckdb_client, output_folder)
            )
        else:
            if duckdb_client is not None:
                export_dataset_from_duckdb(
                    table_name=output.name,
                    file_path=dataset_files_folder / filename,
                    duckdb_client=duckdb_client,
                    format=output.format,
                    **output.custom or {},
                )
            else:
                assert pg_client is not None
                export_dataset_from_postgres(
                    table_name=output.name,
                    file_path=dataset_files_folder / filename,
                    pg_client=pg_client,
                    format=output.format,
                    **output.custom or {},
                )
            if from_parquet:
                # exported as-is into raw_exports/; `package` copies it into dataset_files
                manifest.append(_copy_entry(filename))

    geo_client = duckdb_client if duckdb_client is not None else pg_client
    for (format, filename), entries in layered_groups.items():
        assert geo_client is not None
        layers = []
        allow_empty: set[str] = set()
        layer_options: dict[str, dict[str, str]] = {}
        # custom.geometry_name, for the non-parquet FGDB path (parquet-first FGDBs take
        # GEOMETRY_NAME through layer_options instead)
        geometry_names: dict[str, dict[str, str]] = {}
        arcs: dict[str, str] = {}
        for output in entries:
            custom = output.custom or {}
            layer_name = output.layer_name
            logger.info(
                f"Reading table '{output.name}' as layer '{layer_name}' for {filename}"
            )
            if custom.get("spatial", True):
                gdf = _read_filtered_gdf(
                    output.name,
                    geo_client,
                    geom_column=custom.get("geom_column", "geom"),
                    geometry_type=custom.get("geometry_type"),
                    keep_integer_types=custom.get("keep_integer_types", False),
                )
            elif "geometry_type" in custom:
                raise ValueError(
                    f"'{output.name}' sets both spatial: false and geometry_type"
                )
            else:
                gdf = geo_client.read_table_df(output.name)
            layers.append((layer_name, gdf))
            if custom.get("geometry_name"):
                geometry_names[layer_name] = {"GEOMETRY_NAME": custom["geometry_name"]}
            if custom.get("allow_empty"):
                allow_empty.add(layer_name)
            layer_options[layer_name] = {
                **recipe.exports.gdb_layer_options,
                **custom.get("layer_options", {}),
            }
            if from_parquet and custom.get("arcs"):
                # arcs to re-curve the layer from in `package` (curved FGDB features)
                path = (
                    _layers_folder(output_folder, filename)
                    / f"{layer_name}.arcs.parquet"
                )
                path.parent.mkdir(parents=True, exist_ok=True)
                _export_arcs(custom["arcs"], path, duckdb_client)
                arcs[layer_name] = str(path.relative_to(output_folder))
        if from_parquet and format == ExportFormat.gdb:
            manifest.append(
                _write_parquet_layers(
                    filename,
                    layers,
                    allow_empty,
                    layer_options,
                    output_folder,
                    recipe.exports.crs,
                    arcs,
                )
            )
        elif format == ExportFormat.geopackage:
            datastores.write_gpkg(layers, dataset_files_folder / filename, allow_empty)
            if from_parquet:
                manifest.append(_copy_entry(filename))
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
        table_engine: Engine | None = (
            duckdb_client if duckdb_client is not None else pg_client
        )
        assert table_engine is not None
        tables.export_tables(recipe.exports, output_folder, table_engine)

    if from_parquet:
        manifest_dir = output_folder / LAYERS_DIR
        manifest_dir.mkdir(parents=True, exist_ok=True)
        (manifest_dir / LAYER_MANIFEST).write_text(json.dumps(manifest, indent=2))
        logger.info(
            f"Wrote {len(manifest)} parquet exports to package; "
            "`builds export package` folds them into their FGDBs (and zips the outputs)"
        )
    elif recipe.exports.zip_name:
        # the parquet is the package stage's input, not a deliverable
        exclude = (f"{tables.PARQUET_DIR}/*",) if recipe.exports.tables else ()
        _zip_outputs(output_folder, recipe.exports.zip_name, exclude)

    return output_folder


def _layer_parquet(build_folder: Path, layer: dict, tmp: Path) -> Path:
    """The parquet to fold into the FGDB for a manifest layer: as exported, or re-curved
    from its arcs (custom.arcs) into ``tmp``."""
    path = build_folder / layer["path"]
    if not layer.get("arcs"):
        return path
    curved = tmp / f"{layer['name']}.parquet"
    stats = recurve_matched_parquet(path, build_folder / layer["arcs"], curved)
    logger.info(
        f"Re-curved layer {layer['name']}: {stats.curved} of {stats.geometries} "
        f"features curved, {stats.arcs} arcs"
    )
    return curved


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


def _gdb_layer_documentation(
    exports: BuildExports,
) -> dict[tuple[str, str], Callable[[bool], str]]:
    """Esri metadata XML for each gdb layer whose entry names its product-metadata
    dataset (custom.product_metadata: {product, dataset, file_id}), keyed by
    (filename, layer), for the OpenFileGDB DOCUMENTATION layer creation option: a
    function of whether the layer is an attribute table, which decides its system
    fields. Entries without it get no metadata."""
    specs = {
        (str(ds.output_path), ds.layer_name): (ds.custom or {})["product_metadata"]
        for ds in exports.datasets
        if ds.format == ExportFormat.gdb and (ds.custom or {}).get("product_metadata")
    }
    if not specs:
        return {}
    org_md = product_metadata.load()
    documentation: dict[tuple[str, str], Callable[[bool], str]] = {}
    for (filename, layer), spec in specs.items():
        dataset_md = (
            org_md.product(spec["product"])
            .dataset(spec["dataset"])
            .calculate_layer_dataset_metadata(file_id=spec["file_id"], layer=layer)
        )
        documentation[(filename, layer)] = partial(
            _layer_documentation, dataset_md, layer, org_md.esri_system_fields
        )
    return documentation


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


# dataset_files subfolder for shapefiles written from gdb layers (custom.product_metadata.shapefile)
SHAPEFILE_GROUP = "shapefiles"


def _layer_shapefile_specs(exports: BuildExports) -> dict[tuple[str, str], dict]:
    """The product-metadata spec of each gdb layer that also ships as a shapefile
    (custom.product_metadata.shapefile: the dataset's shapefile file id), keyed by
    (filename, layer)."""
    return {
        (str(ds.output_path), ds.layer_name): (ds.custom or {})["product_metadata"]
        for ds in exports.datasets
        if ds.format == ExportFormat.gdb
        and ((ds.custom or {}).get("product_metadata") or {}).get("shapefile")
    }


def _write_layer_shapefile(
    parquet: Path, layer: str, spec: dict, dataset_files: Path, version: str, org_md
) -> Path:
    """Write a gdb layer's parquet as the shapefile its product-metadata dataset ships
    (file ``spec["shapefile"]``): named by that file's filename, under
    dataset_files/shapefiles/, as <stem>_<version>/<stem>.shp + .shp.xml in the zip.

    Field names are the layer's own, cut to 10 characters as ArcGIS exports an FGDB
    layer (``fgdb_field_names``), not the shapefile file's column ``name``s: those are
    also its Socrata display names (lowercased, or longer than a shapefile allows).
    Columns the shapefile file omits (matched by id through the gdb layer's metadata)
    are dropped. See ``write_documented_shapefile`` for the .shp.xml."""
    ds_md = org_md.product(spec["product"]).dataset(spec["dataset"])
    shp_file_id = spec["shapefile"]
    filename = ds_md.get_file_and_overrides(shp_file_id).file.filename
    stem = filename.removesuffix(".zip")
    layer_ids = {
        c.name.lower(): c.id
        for c in ds_md.calculate_layer_dataset_metadata(
            file_id=spec["file_id"], layer=layer
        ).columns
    }
    target = dataset_files / SHAPEFILE_GROUP / filename
    n = write_documented_shapefile(
        parquet,
        target,
        name=stem,
        shp_md=ds_md.calculate_file_dataset_metadata(file_id=shp_file_id),
        column_ids=layer_ids,
        field_names=fgdb_field_names,
        system_fields=_leading_system_fields(org_md.esri_system_fields.shapefile),
        zip_folder=f"{stem}_{version.lower()}",
    )
    logger.info(f"Packaged {n} features from layer {layer} into {target.name}")
    return target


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


def package(
    recipe_lock_path: Path,
    product_path: Path | None = None,
    build_folder: Path | None = None,
) -> Path:
    """Assemble a `package_from_parquet` export's deliverables in the package dir
    ({DCPY_LIFECYCLE_DATA_DIR}/package/<product>/<version>): copy the build artifacts
    into attachments/, then from the build dir's raw_exports/ (per its manifest) copy
    files, format fixed-width files and fold parquet layers into FGDBs (re-curving those
    exported with arcs, and stamping Esri metadata on those whose entry names a
    product-metadata dataset), all into dataset_files/, plus a shapefile of each layer
    whose entry names one (custom.product_metadata.shapefile). Then run the recipe's packaging
    commands (stage_config builds.package; they see BUILD_DIR / PACKAGE_DIR / QA_DIR)
    and zip the outputs if the recipe names a zip. `build_folder`: the build output to
    package (default: the recipe's)."""
    recipe = plan.recipe_from_yaml(Path(recipe_lock_path))
    assert recipe.exports, "No exports defined in recipe"
    assert recipe.version, "Recipe version must be set for packaging"
    build_folder = (
        build_folder
        or recipe.exports.output_folder
        or build_config.get_build_output_dir(
            recipe.product, recipe.version, staged=True
        )
    )
    package_folder = build_config.get_package_output_dir(recipe.product, recipe.version)
    package_folder.mkdir(parents=True, exist_ok=True)
    dataset_files = package_folder / "dataset_files"
    if dataset_files.exists():
        shutil.rmtree(dataset_files)
    dataset_files.mkdir(parents=True)
    _copy_build_artifacts(Path(recipe_lock_path), package_folder)

    manifest_path = build_folder / LAYERS_DIR / LAYER_MANIFEST
    manifest = json.loads(manifest_path.read_text()) if manifest_path.exists() else []
    documentation = _gdb_layer_documentation(recipe.exports)
    shapefiles = _layer_shapefile_specs(recipe.exports)
    org_md = product_metadata.load() if shapefiles else None
    for entry in manifest:
        target = dataset_files / entry["filename"]
        target.parent.mkdir(parents=True, exist_ok=True)
        if entry["format"] == "copy":
            shutil.copy(build_folder / entry["path"], target)
        elif entry["format"] == "dat":
            layout = fixed_width.load_layout(
                (product_path or Path.cwd()) / entry["layout"]
            )
            n = fixed_width.parquet_to_dat(build_folder / entry["path"], layout, target)
            if entry.get("eof_marker"):
                with open(target, "ab") as f:
                    f.write(b"\x1a")
            logger.info(f"Packaged {n} fixed-width lines into {entry['filename']}")
        else:
            with tempfile.TemporaryDirectory() as tmp:
                layers = []
                for layer in entry["layers"]:
                    # a re-curved file declares no geometry type: take the linear one's
                    geometry_type = layer["geometry_type"] or layer_geometry_type(
                        build_folder / layer["path"]
                    )
                    layer_doc = documentation.get((entry["filename"], layer["name"]))
                    layers.append(
                        ParquetLayer(
                            name=layer["name"],
                            path=_layer_parquet(build_folder, layer, Path(tmp)),
                            geometry_type=geometry_type,
                            layer_options=_with_documentation(
                                layer["layer_options"],
                                layer_doc(geometry_type is None) if layer_doc else None,
                            ),
                        )
                    )
                write_gdb_from_parquet(layers, target)
            logger.info(f"Packaged {len(layers)} layers into {entry['filename']}")
            for layer in entry["layers"]:
                spec = shapefiles.get((entry["filename"], layer["name"]))
                if spec:
                    # the exported (linear) parquet: shapefiles can't hold curves
                    _write_layer_shapefile(
                        build_folder / layer["path"],
                        layer["name"],
                        spec,
                        dataset_files,
                        recipe.version,
                        org_md,
                    )

    if build_config.PACKAGE_STAGE_KEY in recipe.stage_config:
        from dcpy.lifecycle.builds.build import run_build_commands

        os.environ.update(
            build_config.stage_dirs_env(recipe.product, recipe.version, build_folder)
        )
        run_build_commands(
            product_path=product_path or Path.cwd(),
            recipe_lock_path=Path(recipe_lock_path),
            stage_key=build_config.PACKAGE_STAGE_KEY,
        )
    if recipe.exports.zip_name:
        _zip_outputs(package_folder, recipe.exports.zip_name)
    return package_folder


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
    """The build's package stage: the recipe's `package` section, or a parquet-first
    export's packaging (folding its layers into its FGDBs)."""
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
