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
    with sa.create_engine(f"{SERVER}/postgres").connect() as conn:
        databases = conn.execute(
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
    engine = sa.create_engine(f"{SERVER}/{database.value}")
    return (engine,)


@app.cell
def _(engine):
    result = mo.sql(
        """
        select table_schema, table_name
        from information_schema.tables
        where table_schema not in ('pg_catalog', 'information_schema')
        order by 1, 2
        """,
        engine=engine,
    )
    return (result,)


if __name__ == "__main__":
    app.run()
