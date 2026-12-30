from datetime import date

from dcpy.lifecycle import connector_registry
from dcpy.lifecycle.scripts import version_health
from dcpy.lifecycle.scripts.version_health import (
    DatasetVersionHealth,
    ProductVersionHealth,
    VersionHealthReport,
)
from pages.version_health import helpers


def test_frames_split_recipe_inputs_from_the_rest():
    report = VersionHealthReport(
        datasets=[
            DatasetVersionHealth(
                "edm.recipes.datasets",
                "dcp_facilities",
                skipped={"20230430": "a date version"},
                freshest="26v1",
                scheme="major_minor",
                unpinned_in=["facilities/recipe"],
            ),
            DatasetVersionHealth(
                "edm.recipes.datasets",
                "nysed_nonpublicenrollment",
                skipped={"test": "doesn't parse"},
                freshest="2025-26",
                scheme="school_year",
                declared=True,
            ),
        ],
        checked=10,
        missing=[],
        listings={"edm.recipes.datasets": "connector listing"},
    )
    inputs, others = helpers.frames(report)
    assert list(inputs.columns) == helpers.COLUMNS
    assert inputs.iloc[0].to_dict() == {
        "store": "edm.recipes.datasets",
        "dataset": "dcp_facilities",
        "unpinned in": "facilities/recipe",
        "pinned in": "",
        "scheme": "major_minor",
        "freshest": "26v1",
        "skipped": "20230430: a date version",
        "missing file type": "",
        "error": "",
    }
    assert list(others["dataset"]) == ["nysed_nonpublicenrollment"]
    assert others.iloc[0]["scheme"] == "school_year (declared)"


def test_products_frame():
    report = VersionHealthReport(
        datasets=[],
        checked=0,
        missing=[],
        listings={},
        products=[
            ProductVersionHealth(
                "pluto",
                "major_minor",
                "4 a year, 2 minors each",
                published=4,
                outside_scheme=["20261201"],
                off_grid=["26v2.3"],
            )
        ],
    )
    frame = helpers.products_frame(report)
    assert list(frame.columns) == helpers.PRODUCT_COLUMNS
    assert frame.iloc[0].to_dict() == {
        "product": "pluto",
        "scheme": "major_minor",
        "cadence": "4 a year, 2 minors each",
        "published": 4,
        "outside the scheme": "20261201",
        "off the cadence": "26v2.3",
        "error": "",
    }


class _Published:
    def __init__(self, listed):
        self.listed = listed

    def list_versions(self, key):
        return self.listed.get(key, [])


def test_products_frame_doesnt_report_patches_of_grid_versions(tmp_path):
    """26v2.1.1 and 26v2.0.1 patch grid versions: valid, so not off the cadence."""
    md = tmp_path / "products" / "pluto"
    md.mkdir(parents=True)
    (md / "metadata.yml").write_text(
        "id: pluto\nversion_scheme: major_minor\ncadence: {per_year: 4, minors: 2}\n"
    )
    connector_registry.connectors.register(
        _Published({"pluto": ["26v2", "26v2.0.1", "26v2.1", "26v2.1.1", "26v5"]}),  # type: ignore[arg-type]
        conn_type="test.published",
    )
    try:
        products = version_health.check_product_versions(
            "test.published", tmp_path, today=date(2026, 12, 8)
        )
    finally:
        connector_registry.reload()
    frame = helpers.products_frame(
        VersionHealthReport(
            datasets=[], checked=0, missing=[], listings={}, products=products
        )
    )
    assert frame.iloc[0]["off the cadence"] == "26v5"
