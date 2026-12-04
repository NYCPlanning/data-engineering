"""DCP's connector config. Point DCPY_CONFIG at these files; see docs/dcpy/README.md."""

from pathlib import Path

_HERE = Path(__file__).parent

# The edm.* stores (DigitalOcean by default), sources, and SFTP hosts.
CONNECTORS = _HERE / "connectors.yml"
# Opt-in: the az.* copy of the storage connectors (Azure Blob through the S3 gateway).
AZ_CONNECTORS = _HERE / "connectors_az.yml"
