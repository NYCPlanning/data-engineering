"""`python -m dcpy`: the generic CLI. Configured by DCPY_SETUP when it's set (DCP's:
`dcpy.gde:setup`); otherwise base registrations only (no connectors, lifecycle's default version
schemes). DCP's CLI is also `python -m dcpy.gde` (or the `dcpy` console script)."""

import sys

from dcpy.lifecycle import _root_cli, setup


def cli():
    setup.ensure()
    if not setup.ran():
        print(f"No setup ran: nothing is configured. {setup.HINT}", file=sys.stderr)
    _root_cli.app()()


if __name__ == "__main__":
    cli()
