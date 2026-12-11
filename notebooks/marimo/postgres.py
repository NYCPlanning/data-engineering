import marimo

__generated_with = "0.26.0"
app = marimo.App(width="medium")

with app.setup(hide_code=True):
    import os

    import marimo as mo
    import sqlalchemy as sa
    from sqlalchemy.pool import NullPool

    # Every connection starts its transactions read-only and stops any statement after 5
    # minutes. A session can turn read-only back off (SET default_transaction_read_only = off),
    # so this guards against accidents only: what really keeps the data safe is that the role
    # in MARIMO_PG_SERVER can only read.
    SESSION_OPTIONS = "-c default_transaction_read_only=on -c statement_timeout=5min"


@app.function
def engine_for(server: str, database: str) -> sa.Engine:
    """An engine for one database on the server. NullPool: each query opens and closes its own
    connection, so an idle notebook holds none."""
    url = sa.make_url(server).set(drivername="postgresql+psycopg2", database=database)
    return sa.create_engine(
        url, poolclass=NullPool, connect_args={"options": SESSION_OPTIONS}
    )


@app.function
def rows(engine: sa.Engine, query: str, **params) -> list[dict]:
    with engine.connect() as conn:
        return [dict(r) for r in conn.execute(sa.text(query), params).mappings()]


@app.cell(hide_code=True)
def _():
    mo.md(r"""
    # Postgres

    Browse and query the team's Postgres server, read-only. Pick a database and a schema below,
    then edit the SQL cell at the bottom.

    The server comes from `MARIMO_PG_SERVER` (`postgresql://user:password@host:port`, optionally
    with `?sslmode=require`), set on the marimo container. Its role should only be able to read.
    On top of that, every connection here runs read-only with a 5 minute statement timeout.
    """)
    return


@app.cell(hide_code=True)
def _():
    server = os.environ.get("MARIMO_PG_SERVER", "")
    mo.stop(
        not server,
        mo.callout(
            mo.md(
                "`MARIMO_PG_SERVER` isn't set, so there's no server to connect to. Ask whoever "
                "runs this marimo to set it to a read-only role's URL, e.g. "
                "`postgresql://de_readonly:<password>@<host>:5432?sslmode=require`."
            ),
            kind="warn",
        ),
    )
    return (server,)


@app.cell(hide_code=True)
def _(server):
    # Databases are listed from the one in the URL, or `postgres` if it names none, and the
    # dropdown starts on it.
    home = sa.make_url(server).database or "postgres"
    databases = [
        r["datname"]
        for r in rows(
            engine_for(server, home),
            """
            select datname from pg_database
            where not datistemplate and datallowconn
              and has_database_privilege(datname, 'CONNECT')
            order by datname
            """,
        )
    ]
    mo.stop(
        not databases,
        mo.callout("This role can't connect to any database.", kind="warn"),
    )
    database = mo.ui.dropdown(
        databases,
        value=home if home in databases else databases[0],
        label="Database",
    )
    database
    return database, databases


@app.cell(hide_code=True)
def _(database, server):
    engine = engine_for(server, database.value)
    schemas = [
        r["nspname"]
        for r in rows(
            engine,
            """
            select nspname from pg_namespace
            where nspname not like 'pg\\_%' and nspname <> 'information_schema'
              and has_schema_privilege(nspname, 'USAGE')
            order by nspname
            """,
        )
    ]
    schema = mo.ui.dropdown(
        schemas,
        value="public" if "public" in schemas else (schemas or [None])[0],
        label="Schema",
    )
    schema
    return engine, schema


@app.cell(hide_code=True)
def _(engine, schema):
    # reltuples is the planner's estimate, as of the last ANALYZE: -1 means never analyzed.
    tables = rows(
        engine,
        """
        select c.relname as name,
               case c.relkind when 'r' then 'table' when 'p' then 'partitioned table'
                              when 'v' then 'view' when 'm' then 'materialized view'
                              when 'f' then 'foreign table' end as kind,
               case when c.reltuples >= 0 then c.reltuples::bigint end as estimated_rows,
               pg_size_pretty(pg_total_relation_size(c.oid)) as size
        from pg_class c join pg_namespace n on n.oid = c.relnamespace
        where n.nspname = :schema and c.relkind in ('r', 'p', 'v', 'm', 'f')
        order by c.relname
        """,
        schema=schema.value,
    )
    mo.ui.table(tables, selection=None, label=f"Tables in {schema.value}")
    return


@app.cell(hide_code=True)
def _():
    mo.md(r"""
    ## Query

    The cell below runs against the database chosen above. Its result is the dataframe `result`.
    """)
    return


@app.cell
def _(engine):
    result = mo.sql(
        """
        select
            current_database() as database,
            current_user as role,
            current_setting('default_transaction_read_only') as read_only,
            version()
        """,
        engine=engine,
    )
    return (result,)


if __name__ == "__main__":
    app.run()
