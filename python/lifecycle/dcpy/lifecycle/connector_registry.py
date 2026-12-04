"""The connectors lifecycle looks up by name (`connectors["edm.recipes.datasets"]`).

They come from the YAML files in DCPY_CONFIG, read on first use; DCP's are in
`dcpy.gde.config` (dcpy-gde). See docs/dcpy/README.md."""

from dcpy.connectors.registry import Connector, ConnectorRegistry

connectors = ConnectorRegistry[Connector].from_config()


def reload():
    """Drop every connector, including ones registered by hand, and read DCPY_CONFIG again on
    next use."""
    connectors.reload()
