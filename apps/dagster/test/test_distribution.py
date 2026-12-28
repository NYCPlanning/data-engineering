"""Distribution: the package and destination assets, the publish, package and distribute jobs
reporting them, the mirror listing them, and auto_distribute launching distribute for packages
a publish or package run reported, never for ones the mirror reported."""

from pathlib import Path

import pytest
import yaml
from builds import assets, jobs, reporting
from builds.jobs import (
    distribute_job,
    distribute_op,
    package_job,
    publish_job,
    run_config,
)
from builds.sensors import distribute_run_key, make_auto_distribute_sensor
from dagster import (
    AssetKey,
    AssetMaterialization,
    DagsterInstance,
    SkipReason,
    build_sensor_context,
)

from dcpy.lifecycle.builds import run as build_run
from dcpy.lifecycle.builds.artifacts import published
from dcpy.lifecycle.builds.artifacts.listing import ProductArtifacts
from dcpy.lifecycle.distribute import requests as distribute_requests
from dcpy.lifecycle.launch import DistributeRequest, PackageRequest, PublishRequest
from dcpy.lifecycle.models import DistributeResult, PackageAssembleResult
from dcpy.lifecycle.package import dataset_packages
from dcpy.lifecycle.stores import packages
from dcpy.lifecycle.stores.models import PublishKey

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


def test_package_assets_for_datasets_packaged_in_build():
    # template's recipe packages four datasets(-variants); only `template` has destinations
    packaged = assets.packaged_in_build([PRODUCT])
    assert packaged == [
        (PRODUCT, "template"),
        (PRODUCT, "template_by_borough"),
        (PRODUCT, "template_curves"),
        (PRODUCT, "template_curves_linear"),
    ]
    found = [assets.Destination(PRODUCT, DATASET, "stack_blob", "storage")]
    keys = {s.key for s in assets.distribution_specs(found, packaged)}
    assert keys == {
        *(assets.package_key(p, d) for p, d in packaged),
        AssetKey([PRODUCT, "template.stack_blob"]),
    }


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


def test_distribute_runs_one_at_a_time():
    """The op is in the `distribute` pool, which dagster.yaml limits to one run, so distribute
    runs for different products queue behind each other."""
    assert distribute_op.pool == jobs.DISTRIBUTE_POOL == "distribute"
    assert [n.definition.pool for n in distribute_job.nodes] == ["distribute"]
    with open(Path(jobs.__file__).parents[1] / "dagster.yaml") as f:
        pools = yaml.safe_load(f)["concurrency"]["pools"]
    assert pools == {"granularity": "run", "default_limit": 1}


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
        # not socrata (auto: false in template's metadata)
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


PUBLISHED_PACKAGES = {
    DATASET: f"{PRODUCT}/{VERSION}/published/package/{DATASET}",
    "template_by_borough": f"{PRODUCT}/{VERSION}/published/package/template_by_borough",
}


@pytest.fixture
def publishes(monkeypatch):
    """Publishing template 24Q3, with two packages built in its build."""
    monkeypatch.setattr(
        build_run, "publish", lambda product, version, **_: PublishKey(product, version)
    )
    monkeypatch.setattr(
        published,
        "get_metadata",
        lambda product, version: type(
            "Metadata",
            (),
            {"approval": None, "draft_revision_name": "1", "build_id": None},
        )(),
    )
    monkeypatch.setattr(
        packages,
        "published_packages",
        lambda product, version: dict(PUBLISHED_PACKAGES),
    )


def _publish(instance):
    request = PublishRequest(product=PRODUCT, version=VERSION)
    return publish_job.execute_in_process(
        run_config=run_config("publish", request), instance=instance
    )


def test_publish_reports_its_packages(publishes):
    instance = DagsterInstance.ephemeral()
    run = _publish(instance)
    assert run.success
    assert _materialized(instance, assets.asset_key(PRODUCT, "published")) == {VERSION}
    for dataset, path in PUBLISHED_PACKAGES.items():
        key = assets.package_key(PRODUCT, dataset)
        assert _materialized(instance, key) == {VERSION}
        event = instance.get_latest_materialization_event(key)
        assert event.asset_materialization.metadata["package"].value == path
        assert event.run_id == run.run_id


def test_auto_distribute_launches_for_publish_runs(publishes):
    instance = DagsterInstance.ephemeral()
    sensor = make_auto_distribute_sensor([PRODUCT])
    _, cursor = _tick(sensor, instance, None)

    run = _publish(instance)
    requests, cursor = _tick(sensor, instance, cursor)
    # template_by_borough has no destinations: only template is distributed
    [request] = requests
    assert request.run_key == distribute_run_key(PRODUCT, VERSION, DATASET)
    assert request.tags == {"product": PRODUCT, "package_run": run.run_id}
    config = request.run_config["ops"]["distribute_version"]["config"]["request"]
    assert DistributeRequest.model_validate(config).destination_ids == [
        "stack_blob",
        "stack_sftp",
    ]
    assert isinstance(_tick(sensor, instance, cursor)[0], SkipReason)


def test_auto_distribute_sees_publish_and_package_runs_alike(publishes, packaged):
    instance = DagsterInstance.ephemeral()
    sensor = make_auto_distribute_sensor([PRODUCT])
    _, cursor = _tick(sensor, instance, None)
    _publish(instance)
    _package(instance)
    [request], _ = _tick(sensor, instance, cursor)
    # one launch per (product, version, dataset), however many runs reported it
    assert request.run_key == distribute_run_key(PRODUCT, VERSION, DATASET)
