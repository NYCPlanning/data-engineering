"""The version health check: datasets whose latest/freshest skip versions, recipe inputs first."""

import json
import os
from datetime import date, datetime, timezone
from pathlib import Path

import pytest

from dcpy.connectors.doctor import Status as doctor_status
from dcpy.connectors.hybrid_pathed_storage import PathedStorageConnector, StorageType
from dcpy.connectors.ingest_datastore import Connector as IngestDatastore
from dcpy.lifecycle import connector_registry, doctor
from dcpy.lifecycle.scripts import version_health

STORE = "edm.recipes.datasets"


def _archive(root: Path, key: str, *versions_in_archive_order: str) -> None:
    """Archive each version, a day apart (config.json's modified time is its archive time)."""
    for i, version in enumerate(versions_in_archive_order):
        folder = root / key / version
        folder.mkdir(parents=True)
        config = folder / "config.json"
        config.write_text(json.dumps({"id": key, "version": version}))
        (folder / f"{key}.parquet").write_text("data")
        t = datetime(2020, 1, 1, tzinfo=timezone.utc).timestamp() + i * 86400
        os.utime(config, (t, t))


def _recipe(products: Path, product: str, body: str) -> None:
    (products / product).mkdir(parents=True)
    (products / product / "recipe.yml").write_text(
        f"name: {product}\nproduct: db-{product}\nversion: 26v1\ninputs:\n{body}"
    )


@pytest.fixture
def store(tmp_path):
    root = tmp_path / "recipes"
    root.mkdir()
    _archive(root, "dcp_facilities", "20210315", "20230430", "23v2", "24v1", "26v1")
    _archive(root, "doe_hszones", "2019-2020", "20240313")
    # declared school_year; one stray date
    _archive(
        root, "nysed_nonpublicenrollment", "2019-20", "2024-25", "2025-26", "20240101"
    )
    _archive(root, "dcp_junk_only", "test", "$VERSION")
    _archive(root, "dcp_clean", "20240101", "20250101")
    _archive(root, "dcp_unused_mixed", "24v1", "20250101", "dcp_unused_internal")
    connector = IngestDatastore(
        conn_type=STORE,
        storage=PathedStorageConnector.from_storage_kwargs(
            conn_type=f"{STORE}.local",
            storage_backend=StorageType.LOCAL,
            local_dir=root,
        ),
    )
    connector_registry.connectors.register(connector, conn_type=STORE)
    yield connector
    connector_registry.reload()


@pytest.fixture
def products(tmp_path):
    products = tmp_path / "products"
    _recipe(
        products,
        "facilities",
        """  datasets:
  - name: dcp_facilities
  - name: nysed_nonpublicenrollment
  - name: dcp_clean
""",
    )
    _recipe(
        products,
        "ceqr",
        """  datasets:
  - name: dcp_facilities
    version: 23v2
  - name: doe_hszones
    version: freshest
  - name: dcp_junk_only
""",
    )
    return products


@pytest.fixture
def templates(tmp_path):
    templates = tmp_path / "templates"
    templates.mkdir()
    (templates / "nysed_nonpublicenrollment.yml").write_text(
        "id: nysed_nonpublicenrollment\nversion_scheme: school_year\n"
    )
    return templates


def _check(products, templates):
    return version_health.check(
        products_dir=products, template_dir=templates, use_provided_listings=False
    )


def test_flags_skipped_versions_recipe_inputs_first(store, products, templates):
    report = _check(products, templates)
    assert report.checked == 6
    assert report.listings == {STORE: "connector listing"}
    by_key = {d.key: d for d in report.datasets}
    assert [d.key for d in report.datasets] == [
        "dcp_facilities",
        "dcp_junk_only",
        "doe_hszones",
        "nysed_nonpublicenrollment",
        "dcp_unused_mixed",
    ]
    assert "dcp_clean" not in by_key

    fac = by_key["dcp_facilities"]
    assert (fac.freshest, fac.scheme, fac.declared) == ("26v1", "major_minor", False)
    assert sorted(fac.skipped) == ["20210315", "20230430"]
    assert (fac.unpinned_in, fac.pinned_in) == (["facilities/recipe"], ["ceqr/recipe"])

    assert by_key["doe_hszones"].freshest == "20240313"
    assert by_key["doe_hszones"].unpinned_in == ["ceqr/recipe"]

    nysed = by_key["nysed_nonpublicenrollment"]
    assert (nysed.freshest, nysed.scheme, nysed.declared) == (
        "2025-26",
        "school_year",
        True,
    )
    assert list(nysed.skipped) == ["20240101"]

    junk = by_key["dcp_junk_only"]
    assert junk.freshest is None and "No eligible versions" in junk.error
    assert junk.affects_recipes

    unused = by_key["dcp_unused_mixed"]
    assert not unused.is_recipe_input
    assert set(unused.skipped) == {"24v1", "dcp_unused_internal"}


def test_recipe_input_from_another_store_is_checked(store, products, templates):
    (products / "lift").mkdir()
    (products / "lift" / "recipe.yml").write_text(
        "name: lift\nproduct: db-lift\nversion: 26v1\ninputs:\n  datasets:\n"
        "  - name: db-cpdb\n    source: not.a.store\n"
    )
    report = _check(products, templates)
    assert "store not.a.store isn't a registered connector; skipped" in report.warnings


def test_provided_listing_replaces_the_connectors(
    store, products, templates, monkeypatch
):
    class _EntryPoint:
        name = "catalog"

        def load(self):
            return lambda s: {"dcp_facilities": {"20210315": None, "26v1": None}}

    monkeypatch.setattr(version_health, "entry_points", lambda group: [_EntryPoint()])
    report = version_health.check(products_dir=products, template_dir=templates)
    assert report.listings == {STORE: "catalog"}
    assert [d.key for d in report.datasets] == ["dcp_facilities"]
    # recipe inputs the listing doesn't have are missing, not version problems
    assert {d.key for d in report.missing} == {
        "doe_hszones",
        "nysed_nonpublicenrollment",
        "dcp_clean",
        "dcp_junk_only",
    }


def test_doctor_section(store, products, templates):
    section = doctor.version_health_section(_check(products, templates))
    text = section.render(verbose=True)
    assert "5 of 6 datasets skip versions or have none eligible, 4 unpinned" in text
    assert "edm.recipes.datasets/dcp_facilities [major_minor]: freshest 26v1" in text
    assert (
        section.status == section.status.FAIL
    )  # dcp_junk_only: unpinned, none eligible


def test_doctor_section_is_opt_in():
    section = doctor._version_health(doctor.Options())
    assert section.summary == "skipped: use --versions"


class _Published:
    def __init__(self, listed):
        self.listed = listed

    def list_versions(self, key):
        return self.listed.get(key, [])


def test_products_published_versions_outside_their_scheme(tmp_path, monkeypatch):
    md = tmp_path / "metadata" / "products"
    (md / "pluto").mkdir(parents=True)
    (md / "pluto" / "metadata.yml").write_text(
        "id: pluto\nversion_scheme: major_minor\ncadence: {per_year: 4, minors: 2}\n"
    )
    published = "test.published"
    connector_registry.connectors.register(
        _Published({"pluto": ["26v1", "26v1.1", "26v2.0.1", "26v2.3", "20261201"]}),  # type: ignore[arg-type]
        conn_type=published,
    )
    try:
        [pluto] = version_health.check_product_versions(
            published, tmp_path / "metadata", today=date(2026, 12, 8)
        )
    finally:
        connector_registry.reload()
    assert pluto.published == 5
    assert pluto.outside_scheme == ["20261201"]
    # 26v2.0.1 patches 26v2, a grid version: valid, not reported
    assert pluto.off_grid == ["26v2.3"]
    assert pluto.grid == 13  # 26v1 .. 26v4.2, then 27v1

    report = version_health.VersionHealthReport(
        datasets=[], checked=0, missing=[], listings={}, products=[pluto]
    )
    text = doctor.version_health_section(report).render(verbose=True)
    assert (
        "product pluto [major_minor, 4 a year, 2 minors each]: 5 published, grid 13; "
        "off the cadence: 26v2.3; outside the scheme: 20261201"
    ) in text
    assert "26v2.0.1" not in text
    assert (
        "1 products declare a version scheme, 1 with published versions outside it"
        in text
    )


def _add_files(root: Path, key: str, version: str, *names: str) -> None:
    for name in names:
        (root / key / version / name).write_text("data")


def test_flags_freshest_without_the_recipes_file_type(
    store, products, templates, tmp_path
):
    root = tmp_path / "recipes"
    _add_files(root, "dcp_clean", "20240101", "dcp_clean.parquet")
    (root / "dcp_clean" / "20250101" / "dcp_clean.parquet").unlink()
    _add_files(root, "dcp_clean", "20250101", "dcp_clean.sql")
    (tmp_path / "products" / "facilities" / "recipe.yml").write_text(
        "name: facilities\nproduct: db-facilities\nversion: 26v1\ninputs:\n"
        "  dataset_defaults:\n    file_type: parquet\n"
        "  datasets:\n  - name: dcp_clean\n"
    )
    report = _check(products, templates)
    gaps = {d.key: d.file_type_gaps for d in report.datasets if d.file_type_gaps}
    assert list(gaps) == ["dcp_clean"]
    [gap] = gaps["dcp_clean"]
    assert gap.recipes == ["facilities/recipe"]
    assert (
        "dcp_clean 20250101 has no parquet file (files: config.json, dcp_clean.sql)"
        in (gap.message)
    )
    assert "the newest version that has one is 20240101" in gap.message

    section = doctor.version_health_section(report)
    failed = [
        line.text
        for line in section.lines
        if line.status == doctor_status.FAIL and "has no parquet" in line.text
    ]
    assert len(failed) == 1 and "unpinned in facilities/recipe" in failed[0]


def test_pinned_input_is_not_checked_for_file_type(
    store, products, templates, tmp_path
):
    root = tmp_path / "recipes"
    _add_files(root, "dcp_clean", "20240101", "dcp_clean.parquet")
    (root / "dcp_clean" / "20250101" / "dcp_clean.parquet").unlink()
    _add_files(root, "dcp_clean", "20250101", "dcp_clean.sql")
    (tmp_path / "products" / "facilities" / "recipe.yml").write_text(
        "name: facilities\nproduct: db-facilities\nversion: 26v1\ninputs:\n"
        "  dataset_defaults:\n    file_type: parquet\n"
        "  datasets:\n  - name: dcp_clean\n    version: 20240101\n"
    )
    report = _check(products, templates)
    assert not [d for d in report.datasets if d.file_type_gaps]
