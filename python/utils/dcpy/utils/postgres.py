# Deferred annotation evaluation: read_table_gdf()'s return type references geopandas,
# but the import itself is lazy (inside the functions that use it) so dcpy-utils - "pure,
# foundational utilities (no GDAL)" per its own pyproject.toml - stays importable without
# geopandas/GDAL installed unless those specific methods are actually called. The
# TYPE_CHECKING import below is only for mypy/pyright; it's never evaluated at runtime.
from __future__ import annotations

import csv
import os
import subprocess
import sys
from collections import deque
from enum import Enum
from io import StringIO
from pathlib import Path
from typing import TYPE_CHECKING, Literal
from urllib.parse import quote, unquote, urlsplit

import pandas as pd
import typer
from psycopg2.extensions import AsIs
from sqlalchemy import create_engine, dialects, text

from dcpy.utils.logging import logger

if TYPE_CHECKING:
    import geopandas as gpd


class TableType(Enum):
    VIEW = "VIEW"
    BASE_TABLE = "BASE TABLE"
    OTHER = "OTHER"  # Encompasses FOREIGN TABLE, LOCAL TEMPORARY, etc. - we don't expect to encounter these often


DEFAULT_POSTGRES_SCHEMA = "public"
PROTECTED_POSTGRES_SCHEMAS = [
    DEFAULT_POSTGRES_SCHEMA,
    "information_schema",
    "pg_catalog",
]


def generate_engine_uri(
    server_url: str, database: str, schema: str = DEFAULT_POSTGRES_SCHEMA
) -> str:
    # the default postgres schema must always be in the search_path
    schemas = (
        schema
        if schema == DEFAULT_POSTGRES_SCHEMA
        else f"{schema},{DEFAULT_POSTGRES_SCHEMA}"
    )
    options = f"--search_path%3D{schemas}"
    # libpq ignores PGOPTIONS when the connection string sets options, so carry it over
    if os.environ.get("PGOPTIONS"):
        options += "%20" + quote(os.environ["PGOPTIONS"], safe="-")
    return server_url + "/" + database + "?options=" + options


def generate_schema_tests_name(schema: str):
    return schema + "__tests"


PSQL_ERROR_TAIL_LINES = 20


class PsqlError(Exception):
    """psql exited non-zero. The message carries the tail of psql's stderr."""


def _redact_connection(text: str, engine_uri: str) -> str:
    """Strip the connection string, and its password on its own, from psql output."""
    text = text.replace(engine_uri, "<engine_uri>")
    try:
        password = urlsplit(engine_uri).password
    except ValueError:
        password = None
    if password:
        text = text.replace(password, "***").replace(unquote(password), "***")
    return text


def execute_file_via_shell(engine_uri: str, path: Path, **kwargs) -> None:
    """Execute a .sql script at given path using psql CLI and kwargs to set variables.

    psql's stdout and stderr still go to this process's own. On failure, the last
    PSQL_ERROR_TAIL_LINES lines of stderr (psql's ERROR, DETAIL, HINT lines) are put in
    the PsqlError's message, with the connection string redacted.
    """
    cmd = ["psql", engine_uri, "--variable", "ON_ERROR_STOP=1"]
    for name, value in kwargs.items():
        cmd += ["--variable", f"{name}={value}"]
    cmd += ["-f", str(path)]

    tail: deque[str] = deque(maxlen=PSQL_ERROR_TAIL_LINES)
    with subprocess.Popen(
        cmd, stderr=subprocess.PIPE, text=True, errors="replace"
    ) as proc:
        assert proc.stderr is not None
        for line in proc.stderr:
            line = _redact_connection(line, engine_uri)
            sys.stderr.write(line)
            sys.stderr.flush()
            tail.append(line.rstrip("\n"))
    if proc.returncode != 0:
        stderr_tail = "\n".join(tail) if tail else "(no stderr output)"
        raise PsqlError(
            f"{path} has errors! psql exited {proc.returncode}:\n{stderr_tail}"
        )


class PostgresClient:
    """A Postgres database, in one schema. A build engine (dcpy.utils.engines.Engine)."""

    def __init__(
        self,
        *,
        schema: str | None = None,
        database: str | None = None,
        server_url: str | None = None,
    ):
        self.schema = schema if schema else os.environ["BUILD_ENGINE_SCHEMA"]
        self.schema_tests = generate_schema_tests_name(self.schema)
        self.database = database if database else os.environ["BUILD_ENGINE_DB"]
        self.engine_uri = generate_engine_uri(
            server_url if server_url else os.environ["BUILD_ENGINE_SERVER"],
            self.database,
            self.schema,
        )
        self.engine = create_engine(
            self.engine_uri,
            isolation_level="AUTOCOMMIT",
        )
        self.create_schema()

    def connect(self):
        return self.engine.connect()

    def execute_query(self, query: str, *, conn=None, **kwargs) -> None:
        if conn is None:
            with self.connect() as conn:
                conn.execute(statement=text(query), parameters=kwargs)
        else:
            conn.execute(statement=text(query), parameters=kwargs)

    def execute_file(self, path: Path, *, conn=None, **kwargs) -> None:
        """Execute a .sql script at given path using sqlalchemy and kwargs to set variables."""
        with open(path) as query_file:
            query = query_file.read()
        self.execute_query(query, conn=conn, **kwargs)

    def execute_file_via_shell(self, path: Path, **kwargs) -> None:
        """Execute a .sql script at given path using psql CLI and kwargs to set variables."""
        execute_file_via_shell(self.engine_uri, path, **kwargs)

    def execute_select_query(
        self,
        query: str,
        *,
        conn=None,
        **kwargs,
    ) -> pd.DataFrame:
        if conn is None:
            with self.engine.connect() as conn:
                select_records = pd.read_sql(sql=text(query), con=conn, params=kwargs)
        else:
            select_records = pd.read_sql(sql=text(query), con=conn, params=kwargs)
        return select_records

    def read_table_df(
        self,
        table_name: str,
        *,
        conn=None,
        **kwargs,
    ) -> pd.DataFrame:
        if conn is None:
            with self.engine.connect() as conn:
                return pd.read_sql_table(table_name=table_name, con=conn, **kwargs)
        else:
            return pd.read_sql_table(table_name=table_name, con=conn, **kwargs)

    def read_table_gdf(
        self,
        table_name: str,
        geom_column: str = "geom",
        *,
        conn=None,
        **kwargs,
    ) -> gpd.GeoDataFrame:
        import geopandas as gpd

        if conn is None:
            with self.engine.connect() as conn:
                return gpd.read_postgis(
                    table_name, conn, geom_col=geom_column, **kwargs
                )
        else:
            return gpd.read_postgis(table_name, conn, geom_col=geom_column, **kwargs)

    def create_postigs_extension(self) -> None:
        self.execute_query("CREATE EXTENSION POSTGIS")

    def vacuum_database(self) -> None:
        self.execute_query("VACUUM (ANALYZE)")

    def drop_schema(self, schema_name: str | None = None) -> None:
        schema_name = self.schema if not schema_name else schema_name
        if schema_name in PROTECTED_POSTGRES_SCHEMAS:
            raise ValueError(
                f"Cannot delete the protected postgres schema '{schema_name}'"
            )
        logger.info(f"Dropping schema: {schema_name}")
        self.execute_query(
            "DROP SCHEMA IF EXISTS :schema_name CASCADE", schema_name=AsIs(schema_name)
        )

    def create_schema(self) -> None:
        self.execute_query(
            "CREATE SCHEMA IF NOT EXISTS :schema_name", schema_name=AsIs(self.schema)
        )

    def get_build_schemas(self) -> list[str]:
        schema_names = self.execute_select_query(
            """
            SELECT schema_name FROM information_schema.schemata
            """
        )
        return sorted(
            [
                schema
                for schema in schema_names["schema_name"].to_list()
                if schema not in PROTECTED_POSTGRES_SCHEMAS
            ]
        )

    def get_schema_tables(self) -> list[str]:
        select_table_names = self.execute_select_query(
            """
            SELECT table_name FROM information_schema.tables WHERE table_schema = :table_schema
            """,
            table_schema=self.schema,
        )
        all_table_names = sorted(select_table_names["table_name"].to_list())
        postgis_tables = [
            "spatial_ref_sys",
            "geography_columns",
            "geometry_columns",
        ]
        table_names = [
            table_name
            for table_name in all_table_names
            if table_name not in postgis_tables
        ]
        return table_names

    def get_table_type(self, table_name: str, schema: str | None = None) -> TableType:
        """Get the type of a table (VIEW, BASE TABLE, etc.)"""
        schema_to_check = schema or self.schema
        result = self.execute_select_query(
            "SELECT table_type FROM information_schema.tables WHERE table_schema = :schema AND table_name = :table_name",
            schema=schema_to_check,
            table_name=table_name,
        )
        if result.empty:
            raise ValueError(
                f"Table '{table_name}' not found in schema '{schema_to_check}'"
            )
        raw_type = result.iloc[0]["table_type"]

        # Map raw PostgreSQL table types to our enum
        if raw_type == "VIEW":
            return TableType.VIEW
        elif raw_type == "BASE TABLE":
            return TableType.BASE_TABLE
        else:
            return TableType.OTHER

    def is_view(self, table_name: str, schema: str | None = None) -> bool:
        """Check if a table is a view"""
        return self.get_table_type(table_name, schema) == TableType.VIEW

    def table_or_view_exists(self, table_name: str, schema: str | None = None) -> bool:
        """Check if a table or view exists in the schema"""
        result = self.execute_select_query(
            """
            SELECT COUNT(*) AS count FROM information_schema.tables
            WHERE table_schema = :schema AND table_name = :table_name
            """,
            schema=schema or self.schema,
            table_name=table_name,
        )
        return result.iloc[0]["count"] > 0

    def set_table_schema(self, table, *, old_schema, new_schema):
        """Set the schema for a table."""
        self.execute_query(
            "ALTER TABLE :table_with_schema SET SCHEMA :new_schema;",
            table_with_schema=AsIs(f"{old_schema}.{table}"),
            new_schema=AsIs(new_schema),
        )

    def rename_table(self, *, old_name: str, new_name: str):
        return self.execute_query(
            """
            ALTER TABLE :old_name RENAME TO :new_name;
            """,
            old_name=AsIs(old_name),
            new_name=AsIs(new_name),
        )

    def get_table_columns(
        self, table_name: str, schema: str | None = None
    ) -> list[str]:
        column_names = self.execute_select_query(
            """
            SELECT column_name FROM information_schema.columns
            WHERE table_schema = ':table_schema'
            AND table_name   = ':table_name';
            """,
            table_schema=AsIs(schema or self.schema),
            table_name=AsIs(table_name),
        )
        return sorted(column_names["column_name"])

    def get_column_types(
        self, table_name: str, schema: str | None = None
    ) -> dict[str, str]:
        columns = self.execute_select_query(
            """
            SELECT
                column_name,
                CASE
                    WHEN data_type = 'USER-DEFINED' THEN udt_name
                    ELSE data_type
                END AS data_type
            FROM information_schema.columns
            WHERE table_schema = ':table_schema'
            AND table_name = ':table_name';
            """,
            table_schema=AsIs(schema or self.schema),
            table_name=AsIs(table_name),
        )
        return {r["column_name"]: r["data_type"] for _, r in columns.iterrows()}

    def get_integer_column_dtypes(
        self, table_name: str, schema: str | None = None
    ) -> dict[str, str]:
        """Pandas nullable integer dtype for each whole-number column of a table.

        smallint/integer/bigint get Int16/Int32/Int64, and numeric with no decimal
        places (e.g. numeric(10, 0)) gets Int64. See datastores.apply_integer_dtypes.
        """
        columns = self.execute_select_query(
            """
            SELECT column_name, data_type, numeric_scale
            FROM information_schema.columns
            WHERE table_schema = ':table_schema'
            AND table_name = ':table_name';
            """,
            table_schema=AsIs(schema or self.schema),
            table_name=AsIs(table_name),
        )
        by_type = {"smallint": "Int16", "integer": "Int32", "bigint": "Int64"}
        dtypes = {}
        for _, r in columns.iterrows():
            if r["data_type"] in by_type:
                dtypes[r["column_name"]] = by_type[r["data_type"]]
            elif r["data_type"] == "numeric" and r["numeric_scale"] == 0:
                dtypes[r["column_name"]] = "Int64"
        return dtypes

    def get_geometry_columns(self, table_name: str) -> set[str]:
        columns = self.execute_select_query(
            """
            SELECT
                column_name
            FROM information_schema.columns
            WHERE
                table_schema = ':table_schema'
                AND table_name = ':table_name'
                AND data_type = 'USER-DEFINED'
                AND udt_name = 'geometry';
            """,
            table_schema=AsIs(self.schema),
            table_name=AsIs(table_name),
        )
        return set(columns["column_name"])

    # --- dcpy.utils.engines.Engine

    def relation(self, name: str) -> str:
        """A table in this schema, for SQL."""
        return f'"{self.schema}"."{name}"'

    def table_exists(self, name: str) -> bool:
        return self.table_or_view_exists(name)

    def geometry_columns(self, table: str) -> list[str]:
        return sorted(self.get_geometry_columns(table))

    def read_geodataframe(
        self, query: str, geom_column: str, crs: str | None = None
    ) -> gpd.GeoDataFrame:
        """A query's rows as a GeoDataFrame. Its CRS is the geometry's SRID, else
        ``crs``."""
        import geopandas as gpd

        with self.engine.connect() as conn:
            gdf = gpd.read_postgis(text(query), conn, geom_col=geom_column)
        if gdf.crs is None and crs:
            gdf = gdf.set_crs(crs)
        return gdf

    def query_to_parquet(self, query: str, path: Path) -> None:
        """Write a query's rows to a Parquet file, through a DataFrame (not streamed)."""
        self.execute_select_query(query).to_parquet(path, index=False)

    def query_to_typed_parquet(
        self,
        query: str,
        path: Path,
        *,
        geom_column: str | None = None,
        crs: str | None = None,
    ) -> int:
        """Stream a query's rows to (Geo)Parquet with each column's declared type (see
        dcpy.utils.postgres_parquet). Returns the row count."""
        from dcpy.utils import postgres_parquet

        raw = self.engine.raw_connection()
        try:
            return postgres_parquet.write(
                raw.driver_connection, query, path, geom_column=geom_column, crs=crs
            )
        finally:
            raw.close()

    def cast_double(self, expr: str) -> str:
        return f"{expr}::double precision"

    def query_to_df(self, query: str) -> pd.DataFrame:
        return self.execute_select_query(query)

    def clear_schema(self) -> None:
        """Drop the schema and its dbt tests schema, and create it empty. Leaves `public`
        alone."""
        if self.schema != DEFAULT_POSTGRES_SCHEMA:
            self.drop_schema()
            self.drop_schema(self.schema_tests)
            self.create_schema()

    def export_to_parquet(
        self, table_name: str, output_path: Path, *, query: str | None = None
    ) -> None:
        """Write a table (or a query's rows) to a Parquet file, through a DataFrame.
        Geometry read as a WKBElement (geoalchemy2) is written as its hex WKB."""
        df = (
            self.execute_select_query(query)
            if query
            else self.read_table_df(table_name)
        )
        try:
            from geoalchemy2.elements import WKBElement
        except ImportError:  # without geoalchemy2, nothing is read as a WKBElement
            WKBElement = None  # type: ignore[assignment,misc]
        if WKBElement is not None:
            for col in df.columns:
                if len(df) > 0 and isinstance(df[col].iloc[0], WKBElement):
                    df[col] = df[col].apply(lambda x: x.desc if x is not None else None)
        df.to_parquet(output_path, index=False)

    def add_pk(self, table: str, id_column: str = "id"):
        self.execute_query(
            'ALTER TABLE ":schema".":table" ADD COLUMN ":id_column" SERIAL CONSTRAINT ":constraint" PRIMARY KEY;',
            schema=AsIs(self.schema),
            table=AsIs(table),
            id_column=AsIs(id_column),
            constraint=AsIs(f"{table}_pk"),
        )

    def truncate_table(self, table: str):
        self.execute_query(
            'TRUNCATE ":schema".":table";',
            schema=AsIs(self.schema),
            table=AsIs(table),
        )

    def drop_table(self, table):
        self.execute_query(
            'DROP TABLE IF EXISTS ":schema".":table" CASCADE;',
            schema=AsIs(self.schema),
            table=AsIs(table),
        )

    def add_table_column(
        self,
        table_name: str,
        *,
        col_name: str,
        col_type: str,
        default_value: str = "",
    ):
        q = f"ALTER TABLE {table_name} ADD COLUMN {col_name} {col_type}"
        if default_value:
            q += f" DEFAULT '{default_value}'"
        self.execute_query(q + ";")

    def get_table_row_count(self, table_name: str) -> int:
        row_counts = self.execute_select_query(
            """
            SELECT c.reltuples::bigint AS row_count
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE c.relname = ':table_name'
            AND n.nspname = ':table_schema';
            """,
            table_schema=AsIs(self.schema),
            table_name=AsIs(table_name),
        )
        return int(row_counts["row_count"][0])

    def create_table_from_csv(
        self, file_path: Path, table_name: str | None = None
    ) -> None:
        table_name = table_name or file_path.stem
        pd.read_csv(file_path).to_sql(
            name=table_name,
            con=self.engine,
            index=False,
            if_exists="replace",
            method=insert_copy,
        )

    def import_pg_dump(
        self,
        pg_dump_path: Path,
        *,
        pg_dump_table_name: str,
        target_table_name: str | None = None,
    ):
        """Import a pg_dump file into the specified schema.

        NOTE: supplying the pg_dump_table_name is a really unfortunate hack.
        We could potentially parse the pg_dump for table_name.
        ----------
        pg_dump_table_name : name of the table, as specified pg_dump file
        """
        execute_file_via_shell(self.engine_uri, pg_dump_path)
        if self.schema != DEFAULT_POSTGRES_SCHEMA:
            self.set_table_schema(
                pg_dump_table_name,
                old_schema=DEFAULT_POSTGRES_SCHEMA,
                new_schema=self.schema,
            )

        if target_table_name is not None and target_table_name != pg_dump_table_name:
            self.rename_table(old_name=pg_dump_table_name, new_name=target_table_name)
            self.execute_query(
                f"ALTER TABLE {target_table_name} RENAME CONSTRAINT {pg_dump_table_name}_pk TO {target_table_name}_pk"
            )
            self.execute_query(
                f"ALTER INDEX IF EXISTS {pg_dump_table_name}_wkb_geometry_geom_idx RENAME TO {target_table_name}_wkb_geometry_geom_idx"
            )
            self.execute_query(
                f"ALTER SEQUENCE IF EXISTS {pg_dump_table_name}_ogc_fid_seq RENAME TO {target_table_name}_ogc_fid_seq"
            )

    def insert_dataframe(
        self,
        df: pd.DataFrame,
        table_name: str,
        schema: str | None = None,
        if_exists: Literal["fail", "replace", "append"] = "replace",
    ):
        import geopandas as gpd

        # our custom insert method seems to make this not work properly, so need to manually drop first
        with self.connect() as conn:
            with conn.begin():
                if if_exists == "replace":
                    self.execute_query(
                        'DROP TABLE IF EXISTS ":table_name" CASCADE;',
                        table_name=AsIs(table_name),
                        conn=conn,
                    )
                if (
                    if_exists == "append"
                    and isinstance(df, gpd.GeoDataFrame)
                    and len(df)
                    and df.geometry.isna().all()
                ):
                    # to_postgis raises on a frame with no geometries ("No valid
                    # geometries in the data"); appended as a plain frame, the
                    # geometry column lands as NULLs
                    df = pd.DataFrame(df).assign(**{df.geometry.name: None})
                if isinstance(df, gpd.GeoDataFrame):
                    df.to_postgis(
                        name=table_name,
                        schema=schema or self.schema,
                        con=conn,
                        if_exists=if_exists,
                        index=False,
                    )
                else:
                    df.to_sql(
                        table_name,
                        schema=schema or self.schema,
                        con=conn,
                        if_exists=if_exists,
                        index=False,
                        dtype={
                            "geo_1b": dialects.postgresql.JSON,
                            "geo_bl": dialects.postgresql.JSON,
                            "geo_bn": dialects.postgresql.JSON,
                        },
                        method=insert_copy,
                    )

    def export_to_csv(
        self,
        table_name: str,
        output_path: Path,
        *,
        query: str | None = None,
        columns: list[str] | None = None,
        include_header: bool = True,
    ) -> None:
        dbapi_conn = self.engine.raw_connection()
        try:
            with dbapi_conn.cursor() as cur:
                header_clause = "WITH CSV HEADER" if include_header else "WITH CSV"

                if query:
                    copy_sql = f"COPY ({query}) TO STDOUT {header_clause}"
                else:
                    full_table_name = f'"{self.schema}"."{table_name}"'
                    if columns:
                        columns_str = ", ".join(f'"{col}"' for col in columns)
                        copy_sql = f"COPY {full_table_name} ({columns_str}) TO STDOUT {header_clause}"
                    else:
                        copy_sql = f"COPY {full_table_name} TO STDOUT {header_clause}"

                with open(output_path, "w") as f:
                    cur.copy_expert(copy_sql, f)
        finally:
            dbapi_conn.close()

    def create_view(self, table_name: str, from_schema: str) -> str:
        """Create a view in the current schema."""
        self.execute_query(f'''
            CREATE VIEW "{self.schema}"."{table_name}" AS
            SELECT * FROM "{from_schema}"."{table_name}"
            ''')
        logger.info(
            f"Created view {table_name} in schema {self.schema} referencing {from_schema}.{table_name}"
        )

        return table_name

    def copy_table(self, from_table_name: str, from_schema: str) -> str:
        """Copy a table."""
        self.execute_query(f'''
        CREATE TABLE "{self.schema}"."{from_table_name}" AS
        SELECT * FROM "{from_schema}"."{from_table_name}"
        ''')
        logger.info(
            f"Copied table {from_table_name} from schema {from_schema} to schema {self.schema}"
        )

        return from_table_name


def insert_copy(table, conn, keys, data_iter):
    """
    Execute SQL statement inserting data.
    Parameters
    ----------
    table : pandas.io.sql.SQLTable
    conn : sqlalchemy.engine.Engine or sqlalchemy.engine.Connection
    keys : list of str Column names
    data_iter : Iterable that iterates the values to be inserted
    """
    dbapi_conn = conn.connection
    with dbapi_conn.cursor() as cur:
        s_buf = StringIO()
        writer = csv.writer(s_buf)
        writer.writerows(data_iter)
        s_buf.seek(0)

        columns = ", ".join('"{}"'.format(k) for k in keys)
        if table.schema:
            table_name = "{}.{}".format(table.schema, table.name)
        else:
            table_name = table.name

        sql = "COPY {} ({}) FROM STDIN WITH CSV".format(table_name, columns)
        cur.copy_expert(sql=sql, file=s_buf)


app = typer.Typer(add_completion=False)


@app.command("import_pg_dump")
def _cli_wrapper_import_pg_dump(
    file_path: Path = typer.Argument(),
    table_name: str = typer.Argument(),
) -> None:
    PostgresClient().import_pg_dump(file_path, pg_dump_table_name=table_name)


@app.command("import_csv")
def _cli_wrapper_create_table_from_csv(
    file_path: Path = typer.Argument(),
    table_name: str = typer.Option(None, "-t", "--table-name"),
) -> None:
    PostgresClient().create_table_from_csv(file_path, table_name)


if __name__ == "__main__":
    app()
