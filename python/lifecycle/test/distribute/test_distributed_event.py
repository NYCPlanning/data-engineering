"""A successful push to a connector destination emits DatasetDistributed; a failed one doesn't."""

from pathlib import Path
from types import SimpleNamespace

import pytest

from dcpy.lifecycle import distribute, events


@pytest.fixture
def emitted(monkeypatch):
    seen: list = []
    monkeypatch.setattr(events, "_handlers", [("test", seen.append)])
    return seen


def _setup(monkeypatch, push):
    dest = SimpleNamespace(type="open_data")
    dataset = SimpleNamespace(get_destination=lambda _: dest)
    org = SimpleNamespace(product=lambda _: SimpleNamespace(dataset=lambda _: dataset))
    monkeypatch.setattr(distribute.product_metadata, "load", lambda **_: org)
    monkeypatch.setattr(
        distribute,
        "connectors",
        SimpleNamespace(push={"open_data": SimpleNamespace(push=push)}),
    )


def _distribute(publish=True):
    return distribute.to_dataset_destination(
        "pluto",
        "pluto",
        "25v4",
        "socrata",
        Path("pkg"),
        publish=publish,
        metadata_only=False,
    )


@pytest.mark.parametrize("publish", [True, False])
def test_success_emits(monkeypatch, emitted, publish):
    _setup(monkeypatch, lambda **_: "ok")
    assert _distribute(publish).success
    assert emitted == [
        events.DatasetDistributed(
            store="open_data",
            product="pluto",
            dataset="pluto",
            destination_id="socrata",
            version="25v4",
            published=publish,
        )
    ]


def test_failure_emits_nothing(monkeypatch, emitted):
    def boom(**_):
        raise RuntimeError("socrata down")

    _setup(monkeypatch, boom)
    assert not _distribute().success
    assert emitted == []
