"""The connectors lifecycle looks up by name (`connectors["edm.recipes.datasets"]`).

Empty until a setup function registers some (`dcpy.lifecycle.setup`); DCP's is
`dcpy.gde.setup()` (dcpy-gde). See docs/dcpy/README.md."""

from dcpy.connectors.registry import Connector, ConnectorRegistry
from dcpy.lifecycle import setup

connectors = ConnectorRegistry[Connector](hint=setup.HINT)


def reload():
    """Drop every connector, including ones registered by hand, and run the setups that ran
    again, so each connector is rebuilt (from the current environment) on its next lookup."""
    connectors.clear()
    setup.rerun()
