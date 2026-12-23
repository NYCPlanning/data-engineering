"""Distribution: the package and destination assets, the package and distribute jobs reporting
them, the mirror listing them, and auto_distribute launching distribute for packages the
package job wrote, never for ones the mirror reported."""

import pytest
from builds import assets, reporting
from builds.jobs import distribute_job, package_job, run_config
from builds.sensors import distribute_run_key, make_auto_distribute_sensor
from dagster import (
    AssetKey,
    AssetMaterialization,
    DagsterInstance,
    SkipReason,
    build_sensor_context,
)

from dcpy.lifecycle.builds.artifacts.listing import ProductArtifacts
from dcpy.lifecycle.distribute import requests as distribute_requests
from dcpy.lifecycle.launch import DistributeRequest, PackageRequest
from dcpy.lifecycle.models import DistributeResult, PackageAssembleResult
from dcpy.lifecycle.package import dataset_packages

PRODUCT = "template"
DATASET = "template"
VERSION = "24Q3"


def test_keys_groups_and_kinds():
    found = [
        assets.Destination(PRODUCT, DATASET, "socrata", "open_data"),
        assets.Destination(PRODUCT, DATASET, "stack_sftp", "storage"),
    ]
    specs = {s.key: s for s in assets.distribution_specs(found)}
    package = specs[AssetKey([PRODUCT, "template.package"])]
    socrata = specs[AssetKey([PRODUCT, "template.socrata"])]
    assert set(specs) == {
        package.key,
        socrata.key,
        AssetKey([PRODUCT, "template.stack_sftp"]),
    }
    assert package.group_name == socrata.group_name == "product_template_distribution"
    assert [d.asset_key for d in package.deps] == [AssetKey([PRODUCT, "published"])]
    assert [d.asset_key for d in socrata.deps] == [package.key]
    assert package.kinds == {"package"}
    assert socrata.kinds == {"socrata"}
    assert {k: v for k, v in socrata.tags.items() if "/" not in k} == {
        "product": PRODUCT,
        "dataset": DATASET,
        "destination": "socrata",
    }
    # one partitions definition for the product's versions, by its pinned name
    assert package.partitions_def.name == socrata.partitions_def.name
    assert package.partitions_def.name == "template__published"
    assert {s.group_name for s in assets.product_specs(PRODUCT)} == {"product_template"}
    assert assets.packaged_dataset(package.key) == (PRODUCT, DATASET)
    assert assets.packaged_dataset(socrata.key) is None


def test_listed_includes_packages_and_receipts():
    artifacts = ProductArtifacts(
        PRODUCT,
        published=[VERSION],
        packages=[(VERSION, DATASET)],
        receipts=[(VERSION, DATASET, "stack_blob")],
    )
    listed = {(p.asset, p.partitions_def, p.key) for p in reporting.listed(artifacts)}
    assert listed == {
        (AssetKey([PRODUCT, "published"]), "template__published", VERSION),
        (AssetKey([PRODUCT, "template.package"]), "template__published", VERSION),
        (AssetKey([PRODUCT, "template.stack_blob"]), "template__published", VERSION),
    }


def _package_result(dataset: str, written: bool, success: bool = True):
    return PackageAssembleResult(
        product=PRODUCT,
        dataset=dataset,
        version=VERSION,
        success=success,
        source_id="published",
        key=f"{PRODUCT}/{VERSION}/packages/{dataset}",
        written=written,
    )


def _materialized(instance, key: AssetKey) -> set[str]:
    return set(instance.get_materialized_partitions(key))


@pytest.fixture
def packaged(monkeypatch):
    """The package job's results: `template` written, `other` already there."""
    results = [_package_result(DATASET, True), _package_result("other", False)]
    monkeypatch.setattr(dataset_packages, "run_request", lambda request: results)
    return results


def _package(instance):
    request = PackageRequest(product=PRODUCT, source="published", version=VERSION)
    return package_job.execute_in_process(
        run_config=run_config("package_datasets", request), instance=instance
    )


def test_package_job_reports_packages_written(packaged):
    instance = DagsterInstance.ephemeral()
    assert _package(instance).success
    assert _materialized(instance, assets.package_key(PRODUCT, DATASET)) == {VERSION}
    # the same files were already there: nothing new to report
    assert not _materialized(instance, assets.package_key(PRODUCT, "other"))


def test_distribute_job_reports_receipts(monkeypatch):
    receipt = f"{PRODUCT}/{VERSION}/distribution/receipts/template.stack_blob/20261217T000000Z.json"
    results = [
        DistributeResult(
            product=PRODUCT,
            dataset=DATASET,
            version=VERSION,
            success=True,
            destination_id="stack_blob",
            receipt=receipt,
        ),
        DistributeResult(
            product=PRODUCT,
            dataset=DATASET,
            version=VERSION,
            success=False,
            destination_id="stack_sftp",
        ),
    ]
    monkeypatch.setattr(distribute_requests, "run_request", lambda request: results)
    instance = DagsterInstance.ephemeral()
    result = distribute_job.execute_in_process(
        run_config=run_config(
            "distribute", DistributeRequest(product=PRODUCT, version=VERSION)
        ),
        instance=instance,
        raise_on_error=False,
    )
    assert not result.success  # stack_sftp failed
    blob = assets.destination_key(PRODUCT, DATASET, "stack_blob")
    assert _materialized(instance, blob) == {VERSION}
    assert not _materialized(
        instance, assets.destination_key(PRODUCT, DATASET, "stack_sftp")
    )
    event = instance.get_latest_materialization_event(blob)
    assert event.asset_materialization.metadata["receipt"].value == receipt


def _tick(sensor, instance, cursor):
    context = build_sensor_context(instance=instance, cursor=cursor)
    return sensor(context), context.cursor


def test_auto_distribute_launches_once_per_package(packaged):
    instance = DagsterInstance.ephemeral()
    sensor = make_auto_distribute_sensor([PRODUCT])

    # a package run before the sensor's first tick isn't distributed
    _package(instance)
    first, cursor = _tick(sensor, instance, None)
    assert isinstance(first, SkipReason)
    assert isinstance(_tick(sensor, instance, cursor)[0], SkipReason)

    # one after it is, to the dataset's automatic destinations
    run = _package(instance)
    requests, cursor = _tick(sensor, instance, cursor)
    [request] = requests
    assert request.run_key == distribute_run_key(PRODUCT, VERSION, DATASET)
    assert request.tags == {"product": PRODUCT, "package_run": run.run_id}
    config = request.run_config["ops"]["distribute_version"]["config"]["request"]
    assert DistributeRequest.model_validate(config) == DistributeRequest(
        product=PRODUCT,
        version=VERSION,
        datasets=[DATASET],
        # not socrata or published (auto: false in template's metadata)
        destination_ids=["stack_blob", "stack_sftp"],
        publish=True,  # automatic pushes publish Socrata's revision
    )
    # and only once
    assert isinstance(_tick(sensor, instance, cursor)[0], SkipReason)


def test_auto_distribute_ignores_the_mirror():
    instance = DagsterInstance.ephemeral()
    sensor = make_auto_distribute_sensor([PRODUCT])
    _, cursor = _tick(sensor, instance, None)
    instance.add_dynamic_partitions("template__published", ["24Q4"])
    instance.report_runless_asset_event(
        AssetMaterialization(
            asset_key=assets.package_key(PRODUCT, DATASET),
            partition="24Q4",
            metadata={"source": "mirror"},
        )
    )
    assert isinstance(_tick(sensor, instance, cursor)[0], SkipReason)
