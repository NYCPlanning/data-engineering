from dcpy.lifecycle.scripts.version_health import (
    DatasetVersionHealth,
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
        "error": "",
    }
    assert list(others["dataset"]) == ["nysed_nonpublicenrollment"]
    assert others.iloc[0]["scheme"] == "school_year (declared)"
