"""Both clients implement dcpy.utils.engines.Engine: DuckDB for real, Postgres with its
queries mocked."""

from unittest.mock import MagicMock, patch

import pandas as pd
import pyarrow.parquet as pq
import pytest

from dcpy.utils import duckdb as duckdb_utils
from dcpy.utils import postgres
from dcpy.utils.engines import Engine


@pytest.fixture
def duck(tmp_path):
    c = duckdb_utils.DuckDBClient(tmp_path / "e.duckdb", "s")
    c.conn.execute(
        "CREATE TABLE s.shapes AS SELECT * FROM (VALUES "
        "(1, ST_GeomFromText('POINT(1 2)'), ST_GeomFromText('POINT(3 4)')), "
        "(2, NULL, NULL)) t (id, geom, b_geom)"
    )
    c.conn.execute("CREATE TABLE s.plain AS SELECT 1 AS a, 'x' AS b")
    yield c
    c.close()


@pytest.fixture
def pg():
    """A PostgresClient without a connection; tests mock what it would query."""
    client = postgres.PostgresClient.__new__(postgres.PostgresClient)
    client.schema = "build"
    client.execute_select_query = MagicMock()  # type: ignore[method-assign]
    client.engine = MagicMock()
    return client


def test_clients_are_engines(duck, pg):
    assert isinstance(duck, Engine)
    assert isinstance(pg, Engine)


# --- DuckDB


def test_duckdb_relation_and_exists(duck):
    assert duck.relation("Plain") == "s.plain"
    assert duck.table_exists("plain")
    assert not duck.table_exists("missing")


def test_duckdb_geometry_columns(duck):
    assert duck.geometry_columns("shapes") == ["b_geom", "geom"]
    assert duck.geometry_columns("plain") == []


def test_duckdb_read_geodataframe(duck):
    gdf = duck.read_geodataframe(
        f"SELECT id, geom FROM {duck.relation('shapes')} ORDER BY id",
        "geom",
        crs="EPSG:2263",
    )
    assert gdf.geometry.name == "geom"
    assert gdf.crs.to_epsg() == 2263  # the geometry has none: the fallback
    assert gdf.geometry.iloc[0].wkt == "POINT (1 2)"
    assert gdf.geometry.iloc[1] is None
    assert (
        duck.read_geodataframe(
            f"SELECT id, geom FROM {duck.relation('shapes')}", "geom"
        ).crs
        is None
    )


def test_duckdb_read_table_gdf_defaults_crs(duck):
    gdf = duck.read_table_gdf("shapes", geom_column="geom")
    assert gdf.crs.to_epsg() == 2263


def test_duckdb_query_to_parquet_and_cast_double(duck, tmp_path):
    path = tmp_path / "out.parquet"
    duck.query_to_parquet(
        f"SELECT {duck.cast_double('a')} AS a, b FROM {duck.relation('plain')}", path
    )
    table = pq.read_table(path)
    assert table.column("a").to_pylist() == [1.0]
    assert str(table.schema.field("a").type) == "double"


def test_duckdb_export_to_parquet_still_works(duck, tmp_path):
    duck.export_to_parquet("plain", tmp_path / "p.parquet")
    assert pq.read_table(tmp_path / "p.parquet").column("b").to_pylist() == ["x"]


# --- Postgres


def test_postgres_relation_and_cast(pg):
    assert pg.relation("Counts") == '"build"."Counts"'
    assert pg.cast_double("x0") == "x0::double precision"


def test_postgres_table_exists(pg):
    pg.execute_select_query.return_value = pd.DataFrame({"count": [1]})
    assert pg.table_exists("counts_arcs")
    kwargs = pg.execute_select_query.call_args.kwargs
    assert kwargs == {"schema": "build", "table_name": "counts_arcs"}
    pg.execute_select_query.return_value = pd.DataFrame({"count": [0]})
    assert not pg.table_exists("nope")


def test_postgres_geometry_columns_sorted(pg):
    pg.execute_select_query.return_value = pd.DataFrame(
        {"column_name": ["geom", "b_geom"]}
    )
    assert pg.geometry_columns("t") == ["b_geom", "geom"]


def test_postgres_query_to_parquet(pg, tmp_path):
    pg.execute_select_query.return_value = pd.DataFrame({"n": [1, 2]})
    pg.query_to_parquet("SELECT n FROM t", tmp_path / "n.parquet")
    pg.execute_select_query.assert_called_once_with("SELECT n FROM t")
    assert pq.read_table(tmp_path / "n.parquet").column_names == ["n"]


def test_postgres_read_geodataframe_falls_back_to_crs(pg):
    import geopandas as gpd
    from shapely import Point

    gdf = gpd.GeoDataFrame({"id": [1]}, geometry=[Point(1, 2)])
    with patch("geopandas.read_postgis", return_value=gdf) as read:
        out = pg.read_geodataframe("SELECT * FROM t", "geom", crs="EPSG:2263")
    assert read.call_args.kwargs["geom_col"] == "geom"
    assert out.crs.to_epsg() == 2263

    stamped = gdf.set_crs("EPSG:4326")
    with patch("geopandas.read_postgis", return_value=stamped):
        out = pg.read_geodataframe("SELECT * FROM t", "geom", crs="EPSG:2263")
    assert out.crs.to_epsg() == 4326
