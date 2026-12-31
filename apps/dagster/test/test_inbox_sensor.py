"""inbox_uploads: each version uploaded of a product made elsewhere launches its build once
settled, unless the version is published."""

from datetime import datetime, timedelta, timezone

from builds import assets
from builds.jobs import run_config
from builds.sensors import make_inbox_sensor, upload_run_key
from dagster import (
    AssetMaterialization,
    DagsterInstance,
    SkipReason,
    build_sensor_context,
)

from dcpy.lifecycle.builds import handed_over
from dcpy.lifecycle.launch import BuildRequest

PRODUCT = "template"


def _upload(version: str, age: timedelta) -> handed_over.Upload:
    return handed_over.Upload(
        product=PRODUCT,
        version=version,
        location=f"edm.private:{PRODUCT}/{version}/",
        time=datetime.now(timezone.utc) - age,
        files=2,
    )


def test_launches_a_build_of_each_settled_unpublished_upload(monkeypatch):
    settled, settling, published = (
        _upload("3", timedelta(hours=1)),
        _upload("4", timedelta(seconds=1)),
        _upload("2", timedelta(days=1)),
    )
    monkeypatch.setattr(handed_over, "uploads", lambda: [published, settled, settling])
    with DagsterInstance.ephemeral() as instance:
        instance.add_dynamic_partitions(
            assets.partitions_def_name(PRODUCT, assets.PUBLISHED), ["2"]
        )
        instance.report_runless_asset_event(
            AssetMaterialization(
                asset_key=assets.asset_key(PRODUCT, assets.PUBLISHED), partition="2"
            )
        )
        [request] = make_inbox_sensor()(build_sensor_context(instance=instance))

    assert request.run_key == upload_run_key(PRODUCT, "3", settled.time)
    assert request.run_config == run_config(
        "build", BuildRequest(product=PRODUCT, version="3")
    )
    assert request.tags == {"product": PRODUCT, "upload": settled.location}


def test_skips_without_uploads(monkeypatch):
    monkeypatch.setattr(handed_over, "uploads", lambda: [])
    with DagsterInstance.ephemeral() as instance:
        result = make_inbox_sensor()(build_sensor_context(instance=instance))
    assert isinstance(result, SkipReason)
