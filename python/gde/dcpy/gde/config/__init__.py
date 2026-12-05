"""DCP's connector and version scheme config. Point DCPY_CONFIG at these files; see docs/dcpy/README.md."""

from pathlib import Path

_HERE = Path(__file__).parent

# The edm.* stores (DigitalOcean by default), sources, SFTP hosts, and version schemes.
CONNECTORS = _HERE / "gde.yml"
# Opt-in: the az.* copy of the storage connectors (Azure Blob through the S3 gateway).
AZ_CONNECTORS = _HERE / "gde_az.yml"
