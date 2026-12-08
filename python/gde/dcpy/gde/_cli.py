"""DCP's CLI (`python -m dcpy.gde`, the `dcpy` console script): `dcpy.gde.setup()`, then the
generic CLI (lifecycle, connectors, utils, doctor) plus services. Commands live next to their
code; this only mounts them."""

import typer

from dcpy.gde import setup


def app() -> typer.Typer:
    setup()
    # after setup: some commands read registrations when they're defined
    from dcpy.lifecycle import _root_cli
    from dcpy.services._cli import app as services_app

    root = _root_cli.app()
    root.add_typer(services_app, name="services")
    return root


def main():
    app()()
