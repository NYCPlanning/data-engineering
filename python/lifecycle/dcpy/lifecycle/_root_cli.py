"""dcpy's root CLI: lifecycle, connectors, utils and `doctor`. `python -m dcpy` runs it with
base registrations only; a house package mounts it after its own setup (DCP's:
`python -m dcpy.gde`, which adds `services`)."""

import typer

import dcpy.connectors._cli as connectors
import dcpy.lifecycle._cli as lifecycle
import dcpy.lifecycle.doctor as doctor
import dcpy.utils._cli as utils


def app() -> typer.Typer:
    root = typer.Typer()
    root.add_typer(lifecycle.app, name="lifecycle")
    root.add_typer(connectors.app, name="connectors")
    root.add_typer(utils.app, name="utils")
    root.command("doctor")(doctor.cli)
    return root
