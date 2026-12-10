import typer

from .catalog import _cli as catalog_cli
from .migrations import _cli as migrations_cli

app = typer.Typer()
app.add_typer(catalog_cli.app, name="catalog")
app.add_typer(migrations_cli.app, name="migrations")
