import typer

from . import (
    current,
    discover,
    downgrade,
    get,
    head,
    new_revision,
    revisions,
    upgrade,
    upgrade_configured,
)

app = typer.Typer(help="App database schemas (Alembic), one migration set per schema")


@app.command("upgrade")
def _cli_upgrade(
    set_name: str = typer.Option(
        None, "--set", "-s", help="Default: every set whose URL env var is set"
    ),
    to: str = typer.Option("head", "--to", help="Revision to upgrade to"),
):
    """Upgrade one set, or every configured set to head. Safe to rerun."""
    if set_name:
        upgrade(get(set_name), to)
    else:
        if to != "head":
            raise typer.BadParameter("--to needs --set")
        done = upgrade_configured()
        print(f"Upgraded: {', '.join(done)}" if done else "No set configured")


@app.command("downgrade")
def _cli_downgrade(
    set_name: str = typer.Option(..., "--set", "-s"),
    to: str = typer.Option(..., "--to", help="Revision to go back to, or `base`"),
):
    """Undo revisions of one set above `--to`; the database ends at `--to`."""
    downgrade(get(set_name), to)


@app.command("current")
def _cli_current(set_name: str = typer.Option(None, "--set", "-s")):
    """Each set's revision in its database, and its head."""
    sets = {set_name: get(set_name)} if set_name else discover()
    for name, ms in sorted(sets.items()):
        at = current(ms) if ms.url() else f"({ms.url_env_var} not set)"
        print(f"{name}\tschema={ms.schema}\tcurrent={at or 'base'}\thead={head(ms)}")


@app.command("history")
def _cli_history(set_name: str = typer.Option(None, "--set", "-s")):
    """Each set's revisions, oldest first."""
    sets = {set_name: get(set_name)} if set_name else discover()
    for name, ms in sorted(sets.items()):
        for r in revisions(ms):
            print(f"{name}\t{r.revision}\t{r.doc}")


@app.command("new")
def _cli_new(
    message: str = typer.Argument(..., help="What the revision does"),
    set_name: str = typer.Option(..., "--set", "-s"),
):
    """Write the set's next revision file, to fill in upgrade() and downgrade() by hand."""
    print(new_revision(get(set_name), message))
