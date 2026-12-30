import json
from collections.abc import Iterator
from pathlib import Path

import geopandas as gpd
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import shapely
from geopandas.io.arrow import _arrow_to_geopandas
from pyarrow import parquet

from dcpy.geospatial import parquet_models as geoparquet


def _is_geoparquet(m: parquet.FileMetaData):
    return m.metadata is not None and geoparquet.GEOPARQUET_METADATA_KEY in m.metadata


def is_geoparquet(filepath: Path) -> bool:
    """Return True if the parquet file carries GeoParquet geometry metadata."""
    return _is_geoparquet(parquet.read_metadata(filepath))


def read_metadata(filepath: Path) -> geoparquet.MetaData:
    """
    Given filepath to GeoParquet file, returns both standard pyarrow parquet FileMetaData
    And geospatial metadata as defined in GeoParquet spec
    """
    parquet_metadata = parquet.read_metadata(filepath)
    if not _is_geoparquet(parquet_metadata):
        raise TypeError(f"{filepath} is not a geoparquet file.")
    assert parquet_metadata.metadata  # this is determined within helper
    geo = parquet_metadata.metadata[geoparquet.GEOPARQUET_METADATA_KEY]
    geo_parquet = geoparquet.GeoParquet(**json.loads(geo))
    return geoparquet.MetaData(file_metadata=parquet_metadata, geo_parquet=geo_parquet)


def read_df(filepath: Path) -> pd.DataFrame:
    """
    Read parquet file either as pd.DataFrame or gpd.GeoDataFrame
    For now, type signature is just pd.DataFrame
    If GeoDataFrame is needed with resulting DataFrame, should check type of object at runtime
    """
    parquet_metadata = parquet.read_metadata(filepath)
    if _is_geoparquet(parquet_metadata):
        return gpd.read_parquet(filepath)
    else:
        return pd.read_parquet(filepath)


def _geo_metadata(pq_file: parquet.ParquetFile) -> dict | None:
    metadata = pq_file.metadata.metadata
    if not metadata or geoparquet.GEOPARQUET_METADATA_KEY not in metadata:
        return None
    return json.loads(metadata[geoparquet.GEOPARQUET_METADATA_KEY])


def _to_df(table: pa.Table, geo_metadata: dict | None) -> pd.DataFrame:
    """Convert an arrow table the way read_df converts a whole file."""
    if geo_metadata is None:
        return table.to_pandas()
    # gpd.read_parquet's own conversion (WKB/geoarrow geometry, CRS, column order),
    # so a batch comes out exactly like the same rows of a whole-file read
    return _arrow_to_geopandas(table, geo_metadata)


def _iter_tables(pq_file: parquet.ParquetFile, batch_size: int) -> Iterator[pa.Table]:
    schema = pq_file.schema_arrow
    yielded = False
    for batch in pq_file.iter_batches(batch_size=batch_size):
        yielded = True
        yield pa.Table.from_batches([batch], schema=schema)
    if not yielded:
        yield schema.empty_table()


def read_sample_df(filepath: Path, batch_size: int) -> pd.DataFrame:
    """A few rows of the file with the dtypes read_df would give the whole file.

    A batch's dtypes can differ from the whole file's: an integer column with nulls
    only in other batches reads as int64 rather than float64, and a column that's
    all null in a batch can't show its type. So this scans the file a batch at a
    time and keeps, per column, one non-null value and a null if the file has any.
    For geoparquet it also keeps one geometry per geometry type (2D and 3D), so
    the sample has the file's mix of geometry types.

    Memory is bounded by batch_size. Pass the sample's dtypes to iter_batches_df to
    cast each batch to match.
    """
    pq_file = parquet.ParquetFile(filepath)
    geo_metadata = _geo_metadata(pq_file)
    schema = pq_file.schema_arrow
    geom_cols = set(geo_metadata["columns"]) if geo_metadata else set()

    values: dict[str, list[pa.Array]] = {name: [] for name in schema.names}
    has_null = dict.fromkeys(schema.names, False)
    geom_kinds: dict[str, set[int]] = {c: set() for c in geom_cols}

    for table in _iter_tables(pq_file, batch_size):
        if geom_cols and table.num_rows:
            geoms = _to_df(table.select(list(geom_cols)), geo_metadata)
        for name in schema.names:
            column = table.column(name).combine_chunks()
            has_null[name] |= column.null_count > 0
            if name in geom_cols:
                if not table.num_rows:
                    continue
                arr = np.asarray(geoms[name].array)
                kinds = shapely.get_type_id(arr) * 2 + shapely.has_z(arr)
                _, first = np.unique(kinds, return_index=True)
                for i in first.tolist():
                    kind = int(kinds[i])
                    if (
                        kind >= 0 and kind not in geom_kinds[name]
                    ):  # missing geometry: -2
                        geom_kinds[name].add(kind)
                        values[name].append(column.slice(i, 1))
            elif not values[name] and column.null_count < len(column):
                values[name].append(pc.drop_null(column).slice(0, 1))

    for name in schema.names:
        if has_null[name]:
            values[name].append(pa.nulls(1, schema.field(name).type))
    n_rows = max((len(v) for v in values.values()), default=0)
    columns = []
    for name in schema.names:
        vals = values[name]
        # pad with a value already in the column, so padding adds no new type or null
        vals = vals + [vals[0]] * (n_rows - len(vals)) if vals else vals
        columns.append(
            pa.concat_arrays(vals) if vals else pa.array([], schema.field(name).type)
        )
    return _to_df(pa.Table.from_arrays(columns, schema=schema), geo_metadata)


def _cast_like(df: pd.DataFrame, dtypes: pd.Series) -> pd.DataFrame:
    """Cast the columns whose whole-file dtype depends on nulls elsewhere in the file:
    integers with nulls read as float64, booleans with nulls as object."""
    for col in df.columns:
        target = dtypes.get(col)
        if target is None or df[col].dtype == target:
            continue
        if (pd.api.types.is_integer_dtype(df[col]) and target == "float64") or (
            pd.api.types.is_bool_dtype(df[col]) and pd.api.types.is_object_dtype(target)
        ):
            df[col] = df[col].astype(target)
    return df


def iter_batches_df(
    filepath: Path, batch_size: int, dtypes: pd.Series | None = None
) -> Iterator[pd.DataFrame]:
    """Yield a parquet file as frames of at most batch_size rows each.

    Lets a caller stream a large file without materializing it all at once. A
    geoparquet comes out as GeoDataFrames, converted as read_df converts the whole
    file. With dtypes (from read_sample_df), each batch is cast to the whole file's
    dtypes. An empty file still yields one empty frame so a downstream table gets
    created with the right columns.
    """
    pq_file = parquet.ParquetFile(filepath)
    geo_metadata = _geo_metadata(pq_file)
    for table in _iter_tables(pq_file, batch_size):
        df = _to_df(table, geo_metadata)
        yield df if dtypes is None else _cast_like(df, dtypes)
