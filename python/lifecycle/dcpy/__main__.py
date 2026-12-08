"""`python -m dcpy`: the generic CLI, with base registrations only (no connectors, lifecycle's
default version schemes). DCP's CLI is `python -m dcpy.gde` (or the `dcpy` console script)."""

import sys

from dcpy.lifecycle import _root_cli, setup


def cli():
    if not setup.ran():
        print(f"No setup ran: nothing is configured. {setup.HINT}", file=sys.stderr)
    _root_cli.app()()


if __name__ == "__main__":
    cli()
