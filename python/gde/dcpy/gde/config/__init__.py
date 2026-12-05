"""DCP's connector and version scheme config. Point DCPY_CONFIG at these files; see docs/dcpy/README.md."""

from pathlib import Path

_HERE = Path(__file__).parent

# The edm.* stores (Azure Blob through the S3 gateway), sources, SFTP hosts, and version schemes.
CONNECTORS = _HERE / "gde.yml"
# Opt-in: do.edm.recipes.datasets, DigitalOcean's edm-recipes, read-only.
DO_CONNECTORS = _HERE / "gde_do.yml"
