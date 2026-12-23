"""Connectors that exist only in the local stack (apps/stack), registered after dcpy.gde.setup()
through DCPY_SETUP_EXTRA=apps.stack.dcpy_setup:setup (see docker-compose.yml): two destinations,
existing connector classes pointed at stack services, an approvals source that stands in for
GitHub, so nothing in the stack calls it, and an ingest group for the group schedule's test."""

import json
import os
from datetime import datetime, timezone
from pathlib import Path

from dcpy.connectors.s3 import S3Connector
from dcpy.connectors.sftp import SFTPConnector
from dcpy.lifecycle.approvals import Approval, ApprovalSource, ReviewRequest
from dcpy.lifecycle.connector_registry import connectors
from dcpy.lifecycle.ingest.groups import IngestGroup, register_group
from dcpy.utils import s3

ORIGIN = "apps.stack.dcpy_setup"
# Its schedule, ingest_stack_test, is stopped like every group's; tests evaluate its tick.
TEST_INGEST_GROUP = IngestGroup(
    name="stack_test", cron="0 0 1 1 *", templates=["stack_scheduled_ingest_test"]
)
# The sftp-server service's test keys live in .devcontainer/sftp, mounted at /stack/sftp.
SFTP_KEYS = Path("/stack/sftp")


class BlobApprovals(ApprovalSource):
    """Approvals as marker objects in a bucket: `approvals/<product>/<version>/<revision>.json`,
    holding the approver and time. `approve` writes one. A review request is a marker too,
    `reviews/<product>/<version>/<revision>.json`, holding the request: the stack's QA issue."""

    bucket: str
    prefix: str = "approvals"
    reviews_prefix: str = "reviews"

    def _key(self, product: str, version: str, revision: str) -> str:
        return f"{self.prefix}/{product}/{version}/{revision}.json"

    def approvals(self, product: str | None = None) -> list[Approval]:
        client = s3.client()
        prefix = f"{self.prefix}/{product}/" if product else f"{self.prefix}/"
        found = []
        pages = client.get_paginator("list_objects_v2").paginate(
            Bucket=self.bucket, Prefix=prefix
        )
        for page in pages:
            for obj in page.get("Contents", []):
                parts = obj["Key"].removeprefix(f"{self.prefix}/").split("/")
                if len(parts) != 3 or not parts[2].endswith(".json"):
                    continue
                body = json.loads(
                    client.get_object(Bucket=self.bucket, Key=obj["Key"])["Body"].read()
                )
                found.append(
                    Approval(
                        product=parts[0],
                        version=parts[1],
                        revision=parts[2].removesuffix(".json"),
                        approver=body["approver"],
                        time=body["time"],
                        link=f"s3://{self.bucket}/{obj['Key']}",
                    )
                )
        return found

    def approve(
        self, product: str, version: str, revision: str, approver: str
    ) -> Approval:
        time = datetime.now(timezone.utc)
        key = self._key(product, version, revision)
        s3.client().put_object(
            Bucket=self.bucket,
            Key=key,
            Body=json.dumps({"approver": approver, "time": time.isoformat()}).encode(),
        )
        return Approval(
            product=product,
            version=version,
            revision=revision,
            approver=approver,
            time=time,
            link=f"s3://{self.bucket}/{key}",
        )

    def request_review(self, request: ReviewRequest) -> str | None:
        key = f"{self.reviews_prefix}/{request.product}/{request.version}/{request.revision}.json"
        client = s3.client()
        if client.list_objects_v2(Bucket=self.bucket, Prefix=key).get("KeyCount"):
            return f"s3://{self.bucket}/{key}"
        client.put_object(
            Bucket=self.bucket, Key=key, Body=request.model_dump_json().encode()
        )
        return f"s3://{self.bucket}/{key}"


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
    # Approvals of drafts, replacing DCP's GitHub source (dcpy lifecycle approvals approve ...)
    connectors.register_factory(
        BlobApprovals,
        conn_type="approvals",
        kwargs=lambda: dict(
            conn_type="approvals",
            bucket=os.environ.get("STACK_APPROVALS_BUCKET") or "stack-destination",
        ),
        origin=ORIGIN,
    )
    register_group(TEST_INGEST_GROUP)


def setup_real_inputs():
    """`setup`, plus builds' input stores (edm.recipes.datasets, edm.recipes.raw_datasets,
    edm.private) on DigitalOcean, read-only: DCPY_SETUP_EXTRA in docker-compose.real-inputs.yml.
    Builds, drafts and published versions stay in the stack's buckets."""
    from dcpy.gde import registrations

    setup()
    registrations.use_digitalocean_inputs(origin=ORIGIN)
