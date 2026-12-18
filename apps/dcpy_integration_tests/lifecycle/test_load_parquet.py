"""Streaming a parquet into Postgres in batches makes the same table as loading the
whole frame."""

import datetime as dt
from pathlib import Path

import geopandas as gpd
import pandas as pd
import pytest
from shapely import MultiPoint, Point, box

from dcpy.geospatial import parquet as geoparquet
from dcpy.lifecycle import data_loader

BATCH_SIZE = 2


@pytest.fixture
def pg(clean_build_engine):
    """clean_build_engine drops the schema; the loader needs it to exist."""
    clean_build_engine.create_schema()
    return clean_build_engine


def _mixed(path: Path) -> Path:
    """Read two rows at a time: the first batch has no nulls, a whole batch has no
    geometry, and a multipoint and a date turn up late."""
    gpd.GeoDataFrame(
        {
            "count": [1, 2, None, 4, 5, 6, 7],
            "flag": [True, False, True, None, False, True, False],
            "name": ["a", "b", None, "d", "e", "f", "g"],
            "late date": [None, None, None, None, dt.date(2026, 1, 1), None, None],
            "all_null": [None] * 7,
            "wkb_geometry": [
                Point(0, 0),
                Point(1, 1),
                None,
                None,
                MultiPoint([(0, 0), (1, 1)]),
                Point(2, 2),
                Point(3, 3),
            ],
        },
        geometry="wkb_geometry",
        crs="EPSG:4326",
    ).to_parquet(path)
    return path


def _uniform(path: Path) -> Path:
    gpd.GeoDataFrame(
        {"id": range(5), "ogc_fid": range(100, 105)},
        geometry=[box(i, i, i + 1, i + 1) for i in range(5)],
        crs="EPSG:2263",
    ).to_parquet(path)
    return path


def _plain(path: Path) -> Path:
    pd.DataFrame({"count": [1, 2, None, 4, 5], "name": list("abcde")}).to_parquet(
        path, index=False
    )
    return path


def _columns(pg_client, table: str) -> pd.DataFrame:
    return pg_client.execute_select_query(
        """
        SELECT column_name, data_type, udt_name FROM information_schema.columns
        WHERE table_schema = :schema AND table_name = :table ORDER BY ordinal_position
        """,
        schema=pg_client.schema,
        table=table,
    )


def _geometry_columns(pg_client, table: str) -> pd.DataFrame:
    return pg_client.execute_select_query(
        """
        SELECT f_geometry_column, type, srid, coord_dimension FROM geometry_columns
        WHERE f_table_schema = :schema AND f_table_name = :table
        """,
        schema=pg_client.schema,
        table=table,
    )


def _rows(pg_client, table: str, geom: str | None) -> pd.DataFrame:
    geom_select = f', ST_AsEWKT("{geom}") AS geom_ewkt' if geom else ""
    return pg_client.execute_select_query(
        f'SELECT *{geom_select} FROM "{pg_client.schema}"."{table}" ORDER BY ogc_fid'
    ).drop(columns=[geom] if geom else [])


@pytest.mark.parametrize(
    "make_file, geom",
    [(_mixed, "wkb_geometry"), (_uniform, "geometry"), (_plain, None)],
)
def test_streamed_load_matches_whole_frame_load(
    pg, tmp_path, monkeypatch, make_file, geom
):
    pg_client = pg
    monkeypatch.setattr(data_loader, "PARQUET_LOAD_BATCH_SIZE", BATCH_SIZE)
    path = make_file(tmp_path / "data.parquet")

    data_loader._load_df(geoparquet.read_df(path), "whole", pg_client)
    data_loader._load_parquet_chunked(path, "streamed", pg_client)

    pd.testing.assert_frame_equal(
        _columns(pg_client, "streamed"), _columns(pg_client, "whole")
    )
    streamed_geom = _geometry_columns(pg_client, "streamed")
    pd.testing.assert_frame_equal(streamed_geom, _geometry_columns(pg_client, "whole"))
    assert len(streamed_geom) == (1 if geom else 0)
    pd.testing.assert_frame_equal(
        _rows(pg_client, "streamed", geom), _rows(pg_client, "whole", geom)
    )


def test_streamed_load_of_mixed_geometry(pg, tmp_path, monkeypatch):
    pg_client = pg
    monkeypatch.setattr(data_loader, "PARQUET_LOAD_BATCH_SIZE", BATCH_SIZE)

    data_loader._load_parquet_chunked(
        _mixed(tmp_path / "data.parquet"), "streamed", pg_client
    )

    geom = _geometry_columns(pg_client, "streamed").iloc[0]
    assert (geom["type"], geom["srid"]) == ("GEOMETRY", 4326)
    types = dict(
        zip(
            *_columns(pg_client, "streamed")[["column_name", "udt_name"]]
            .to_dict("list")
            .values()
        )
    )
    assert types["count"] == "float8"
    assert types["late_date"] == "date"
    assert types["flag"] == "bool"
    assert list(types)[-1] == "ogc_fid"
    assert len(_rows(pg_client, "streamed", "wkb_geometry")) == 7
