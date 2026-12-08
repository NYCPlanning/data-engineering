from datetime import date, datetime, timedelta, timezone

import pytest

from dcpy.gde.versions import CapitalBudget, CapitalBudgetRelease, GeosupportRelease
from dcpy.lifecycle import versions


@pytest.mark.parametrize(
    "version, parsed",
    [
        ["26prelim", CapitalBudget(year=26, release=CapitalBudgetRelease(1))],
        ["24exec", CapitalBudget(year=24, release=CapitalBudgetRelease(2))],
        ["22adopt", CapitalBudget(year=22, release=CapitalBudgetRelease(3))],
        ["25adopt.3", CapitalBudget(year=25, release=CapitalBudgetRelease(3), patch=3)],
        ["25prelim", CapitalBudget(year=25, release=CapitalBudgetRelease(1), patch=0)],
    ],
)
def test_parse(version, parsed):
    assert versions.parse(version) == parsed


@pytest.mark.parametrize("version", ["25PRELIM", "25executive"])
def test_parse_invalid(version):
    with pytest.raises(ValueError):
        versions.parse(version)


def test_dcp_config_registers_its_schemes():
    assert [s.scheme.__name__ for s in versions.schemes()] == [
        "MajorMinor",
        "Date",
        "SchoolYear",
        "CapitalBudget",
        "GeosupportRelease",
    ]


@pytest.mark.parametrize(
    "version, expected",
    [
        ["26c", GeosupportRelease(year=26, release="c")],
        ["26C", GeosupportRelease(year=26, release="c")],
        ["05a", GeosupportRelease(year=5, release="a")],
    ],
)
def test_parse_geosupport_release(version, expected):
    assert versions.parse(version) == expected
    assert versions.parse(version).label == expected.label


def test_geosupport_release_order():
    assert versions.freshest(["25d", "26a", "26c", "26b"]) == "26c"
    # Without archive times, the scheme whose newest version falls in the later year wins;
    # the same year can't be told apart.
    assert versions.freshest(["25d", "20240105"]) == "25d"
    with pytest.raises(ValueError, match="several schemes"):
        versions.freshest(["26a", "20260105"])


def _times(*versions_in_archive_order: str) -> dict[str, datetime]:
    return {
        v: datetime(2020, 1, 1, tzinfo=timezone.utc) + timedelta(days=i)
        for i, v in enumerate(versions_in_archive_order)
    }


def test_cscl_complex_weekly_dates_then_one_release():
    weekly = ["20260105", "20260112", "20260119"]
    # 26a archived last: only Geosupport releases are eligible.
    assert versions.freshest(weekly + ["26a"], archived=_times(*weekly, "26a")) == "26a"
    # a date archived after it: back to dates
    assert (
        versions.freshest(
            weekly + ["26a"], archived=_times("20260105", "26a", "20260112", "20260119")
        )
        == "20260119"
    )


def test_cpdb_published_dates_then_budget_cycles():
    # Published products have no archive times: the budget cycles run to a later year.
    published = ["20210601", "20221115", "23adopt", "24exec", "25adopt", "26exec"]
    e = versions.eligibility(published, key="db-cpdb")
    assert e.freshest == "26exec"
    assert sorted(e.skipped) == ["20210601", "20221115"]


def test_sort_with_dates():
    unsorted = [
        "24exec",
        "2023-03-10",
        "25prelim",
        "2023-05-24",
        "2022-02-05",
        "24prelim",
    ]
    assert [v.label for v in sorted(versions.parse(v) for v in unsorted)] == [
        "2022-02-05",
        "2023-03-10",
        "2023-05-24",
        "24prelim",
        "24exec",
        "25prelim",
    ]


def test_sort_same_year_as_date_fails():
    with pytest.raises(ValueError):
        [
            CapitalBudget(year=25, release=CapitalBudgetRelease(1)),
            versions.Date(date(2025, 1, 1), format=versions.DateVersionFormat.date),
        ].sort()
    with pytest.raises(ValueError):
        versions.is_newer("25adopt", "2025-08-01")


@pytest.mark.parametrize(
    "version_1, version_2, expected",
    [["25exec", "25prelim", True], ["24exec", "25exec", False]],
)
def test_is_newer(version_1, version_2, expected):
    assert versions.is_newer(version_1, version_2) == expected


@pytest.mark.parametrize(
    "bump_type, bump_by, version, expected",
    [
        [None, 1, "24exec", "24adopt"],
        [None, 1, "24adopt", "25prelim"],
        [None, 2, "24adopt", "25exec"],
        [None, 6, "23prelim", "25prelim"],
        [None, 2, "24prelim", "24adopt"],
        ["patch", 1, "24prelim", "24prelim.1"],
        ["patch", 2, "24prelim.2", "24prelim.4"],
    ],
)
def test_bump(bump_type, bump_by, version, expected):
    assert versions.bump(version, bump_type, bump_by).label == expected


def test_group_versions_by_base():
    assert versions.group_versions_by_base(
        "24prelim", ["24adopt", "24prelim.1", "25prelim"]
    ) == ["24prelim.1"]


@pytest.mark.parametrize(
    "version, cycle", [("26a", "2026 Q1"), ("26b", "2026 Q2"), ("26d", "2026 Q4")]
)
def test_geosupport_release_cycle(version, cycle):
    assert GeosupportRelease.try_parse(version).cycle().label == cycle  # type: ignore[union-attr]
    assert GeosupportRelease.try_parse("26e").cycle() is None  # type: ignore[union-attr]


@pytest.mark.parametrize(
    "version, cycle",
    [
        ("26prelim", "2026-01"),
        ("26exec", "2026-04"),
        ("26adopt", "2026-06"),
        ("26adopt.1", "2026-06"),  # a patch keeps its release's month
        ("05prelim", "2005-01"),
    ],
)
def test_capital_budget_cycle(version, cycle):
    """'26' is the calendar year of release (the budget is for fiscal year 2027)."""
    assert CapitalBudget.try_parse(version).cycle().label == cycle  # type: ignore[union-attr]


def test_capital_budget_cycles_follow_release_order():
    releases = [CapitalBudget.try_parse(f"26{r.name}") for r in CapitalBudgetRelease]
    starts = [r.cycle().start for r in releases]  # type: ignore[union-attr]
    assert starts == sorted(starts) and len(set(starts)) == 3
