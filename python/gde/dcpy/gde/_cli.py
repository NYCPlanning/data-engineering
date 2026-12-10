"""DCP's CLI (`python -m dcpy.gde`, the `dcpy` console script): `dcpy.gde.setup()`, then the
generic CLI (lifecycle, connectors, utils, doctor) plus services. Commands live next to their
code; this only mounts them."""

import typer

from dcpy.gde import setup


def app() -> typer.Typer:
    setup()
    # after setup: some commands read registrations when they're defined
    from dcpy.gde.migrate_do_to_azure import app as migrate_do_to_azure_app
    from dcpy.gde.postgres_schemas import app as postgres_schemas_app
    from dcpy.lifecycle import _root_cli
    from dcpy.services._cli import app as services_app

    root = _root_cli.app()
    root.add_typer(services_app, name="services")
    root.add_typer(postgres_schemas_app, name="postgres-schemas")
    root.add_typer(migrate_do_to_azure_app, name="migrate-do-to-azure")
    return root


def main():
    app()()
