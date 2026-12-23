"""dcpy.lifecycle.builds.artifacts.listing: a product's builds, drafts, published versions,
packages and receipts."""

import json

import pytest

from dcpy.lifecycle import connector_registry
from dcpy.lifecycle.builds.artifacts import listing
from dcpy.lifecycle.stores.connectors import (
    BuildsConnector,
    DraftsConnector,
    PublishedConnector,
)
from dcpy.utils import s3

from ..conftest import PUBLISHING_BUCKET

KEYS = [
    "builds/template/20261207T1200-24Q3/build/a.csv",
    "builds/template/20261207T1300-24Q3/build/a.csv",
    "template/24Q3/draft/1/build/a.csv",
    "template/24Q3/draft/2-fixes/build/a.csv",
    "template/24Q3/published/build/a.csv",
    "template/latest/published/build/a.csv",
    # template packages in its build (its recipe's package section): its packages are the
    # published version's package/ folders
    "template/24Q3/published/package/template/dataset_files/a.csv",
    "template/24Q3/published/package/template_curves/dataset_files/a.csv",
    "template/latest/published/package/template/dataset_files/a.csv",
    # not where template's packages are: left out
    "template/24Q3/packages/template_points/dataset_files/a.csv",
    "template/24Q3/distribution/receipts/template.socrata/20261216T153012Z.json",
    "template/24Q3/distribution/receipts/template.socrata/20261216T163012Z.json",
    "template/24Q3/distribution/receipts/template.stack_sftp/20261216T153012Z.json",
    "pluto/26v1/published/build/a.csv",
    # pluto doesn't package in its build: its packages are made from BYTES
    "pluto/26v1/packages/pluto/dataset_files/a.csv",
    "pluto/26v1/published/package/pluto/dataset_files/a.csv",
]


@pytest.fixture
def stores(create_buckets):
    for key in KEYS:
        s3.client().put_object(Bucket=PUBLISHING_BUCKET, Key=key, Body=b"x")
    for name, cls in {
        "edm.publishing.builds": BuildsConnector,
        "edm.publishing.drafts": DraftsConnector,
        "edm.publishing.published": PublishedConnector,
    }.items():
        connector_registry.connectors.register(cls.create(), conn_type=name)
    yield
    connector_registry.connectors.clear()


def test_list_product(stores):
    assert listing.list_product("template") == listing.ProductArtifacts(
        product="template",
        builds=["20261207T1200-24Q3", "20261207T1300-24Q3"],
        drafts=[("24Q3", "1"), ("24Q3", "2-fixes")],
        published=["24Q3"],
        packages=[("24Q3", "template"), ("24Q3", "template_curves")],
        receipts=[("24Q3", "template", "socrata"), ("24Q3", "template", "stack_sftp")],
    )
    assert listing.list_product("nothing") == listing.ProductArtifacts("nothing")


def test_listed_since_goes_round_robin(stores):
    first = listing.listed_since(["template", "pluto", "zap"], None, batch_size=2)
    assert [p.product for p in first.listed] == ["pluto", "template"]
    assert first.listed[0].published == ["26v1"]
    assert first.listed[0].packages == [("26v1", "pluto")]
    second = listing.listed_since(["template", "pluto", "zap"], first.cursor, 2)
    assert [p.product for p in second.listed] == ["zap"]
    assert json.loads(second.cursor) == {"next": 0}
    assert listing.listed_since([], None).listed == []


def test_listed_since_stops_at_its_budget(monkeypatch):
    """Past the budget it stops after the product it's on, and the cursor resumes there."""
    clock = iter(range(0, 100, 10))
    monkeypatch.setattr(listing.time, "monotonic", lambda: next(clock))
    monkeypatch.setattr(listing, "list_product", listing.ProductArtifacts)
    found = listing.listed_since(["a", "b", "c", "d"], None, 10, budget_seconds=15)
    assert [p.product for p in found.listed] == ["a", "b"]
    assert json.loads(found.cursor) == {"next": 2}
