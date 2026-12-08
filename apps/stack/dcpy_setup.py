"""Destinations that exist only in the local stack (apps/stack): existing connector classes
pointed at stack services. Run after dcpy.gde.setup() through
DCPY_SETUP_EXTRA=apps.stack.dcpy_setup:setup (see docker-compose.yml)."""

import os
from pathlib import Path

from dcpy.connectors.s3 import S3Connector
from dcpy.connectors.sftp import SFTPConnector
from dcpy.lifecycle.connector_registry import connectors

ORIGIN = "apps.stack.dcpy_setup"
# The sftp-server service's test keys live in .devcontainer/sftp, mounted at /stack/sftp.
SFTP_KEYS = Path("/stack/sftp")


def setup():
    # A bucket behind the S3 gateway (versitygw over Azurite), through the default AWS_* client.
    connectors.register_factory(
        S3Connector,
        conn_type="stack.blob",
        kwargs=lambda: dict(
            conn_type="stack.blob",
            bucket=os.environ.get("STACK_BLOB_BUCKET") or "stack-destination",
        ),
        origin=ORIGIN,
    )
    # The sftp-server service. Keys are paths under the dedev user's chroot, e.g. upload/<file>.
    connectors.register_factory(
        SFTPConnector,
        conn_type="stack.sftp",
        kwargs=lambda: dict(
            conn_type="stack.sftp",
            hostname=os.environ.get("STACK_SFTP_HOST") or "sftp-server",
            username="dedev",
            port=22,
            private_key_path=str(SFTP_KEYS / "id_rsa_key_integration_test"),
            known_hosts_path=str(SFTP_KEYS / "known_hosts_integration_test"),
        ),
        origin=ORIGIN,
    )
