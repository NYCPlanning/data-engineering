import marimo

__generated_with = "0.26.0"
app = marimo.App(width="medium")

with app.setup(hide_code=True):
    import os

    import marimo as mo
    import sqlalchemy as sa

    # The build engine's server (postgresql://user:password@host:port), as builds use it.
    SERVER = os.environ.get("BUILD_ENGINE_SERVER", "")


@app.cell(hide_code=True)
def _():
    mo.stop(
        not SERVER, mo.callout("`BUILD_ENGINE_SERVER` isn't set here.", kind="warn")
    )
    with sa.create_engine(f"{SERVER}/postgres").connect() as _conn:
        databases = _conn.execute(
            sa.text(
                "select datname from pg_database"
                " where not datistemplate and datallowconn order by datname"
            )
        ).scalars()
        database = mo.ui.dropdown(list(databases), value="postgres", label="Database")
    database
    return (database,)


@app.cell(hide_code=True)
def _(database):
    with sa.create_engine(f"{SERVER}/{database.value}").connect() as _conn:
        schemas = _conn.execute(
            sa.text(
                "select nspname from pg_namespace"
                " where nspname not like 'pg\\_%' and nspname <> 'information_schema'"
                " order by nspname"
            )
        ).scalars()
        schemas = list(schemas)
    schema = mo.ui.dropdown(
        schemas,
        value="public" if "public" in schemas else (schemas or [None])[0],
        label="Schema",
    )
    schema
    return (schema,)


@app.cell(hide_code=True)
def _(database, schema):
    # Unqualified names resolve in the chosen schema, then public (PostGIS lives there).
    engine = sa.create_engine(
        f"{SERVER}/{database.value}",
        connect_args={"options": f'-c search_path="{schema.value}",public'},
    )
    return (engine,)


@app.cell
def _(engine):
    result = mo.sql(
        """
        select table_name, table_type
        from information_schema.tables
        where table_schema = current_schema()
        order by 1
        """,
        engine=engine,
    )
    return (result,)


if __name__ == "__main__":
    app.run()
