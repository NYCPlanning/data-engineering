import typer
from rich.console import Console
from rich.table import Table

from . import ingest_versions
from .db import migrate, query

app = typer.Typer(help="Version catalog (DCPY_CATALOG_PG_URL)")


@app.command("migrate")
def _cli_migrate():
    """Create or update the catalog schema. Safe to rerun."""
    applied = migrate()
    print(f"Applied: {', '.join(applied)}" if applied else "Up to date")


@app.command("refresh")
def _cli_refresh(
    store: list[str] = typer.Option(
        None,
        "--store",
        "-s",
        help=f"Ingest datastore registry name. Repeatable. Default: {ingest_versions.STORES_ENV_VAR}",
    ),
):
    """Sweep ingest datastores and make the catalog's `ingest` rows for them match."""
    from dcpy.connectors.ingest_datastore import Connector as IngestDatastore
    from dcpy.lifecycle.connector_registry import connectors

    names = store or ingest_versions.stores([])
    if not names:
        raise typer.BadParameter(
            f"Name a --store, or set {ingest_versions.STORES_ENV_VAR}"
        )
    for name in names:
        ingest_versions.refresh_store(connectors[name, IngestDatastore], name)


@app.command("refresh-destinations")
def _cli_refresh_destinations(
    product: list[str] = typer.Option(
        None, "--product", "-p", help="Repeatable. Default: every product"
    ),
):
    """Record what's live on products' destinations (e.g. Open Data, Bytes) and their
    published versions."""
    from . import destination_versions

    results = destination_versions.refresh(product or None)
    if any(r.errors for r in results.values()):
        raise typer.Exit(1)


@app.command("show")
def _cli_show(
    domain: str = typer.Option("ingest", "--domain", "-d"),
    key: list[str] = typer.Option(None, "--key", "-k", help="Repeatable"),
    store: str = typer.Option(None, "--store", "-s"),
    latest_only: bool = typer.Option(False, "--latest"),
):
    """List catalog rows, e.g. --domain ingest --key dcp_ct2010."""
    rows = query(domain, store=store, keys=key or None, latest_only=latest_only)
    table = Table("store", "key", "version", "latest", "file types", "archived at")
    for r in rows:
        table.add_row(
            r.store,
            r.key,
            r.version,
            "*" if r.is_latest else "",
            ",".join(r.file_types),
            r.archived_at.isoformat() if r.archived_at else "",
        )
    Console().print(table)
    print(f"{len(rows)} row(s)")
