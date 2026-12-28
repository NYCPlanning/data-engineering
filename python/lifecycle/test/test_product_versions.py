"""A product's declared version scheme and cadence: the grid, cycles, and checks."""

import itertools
from datetime import date

import pytest
from pydantic import ValidationError

from dcpy.lifecycle import dataset_versions, product_versions, versions
from dcpy.product_metadata.models.metadata.org import Cadence

# PLUTO's published versions since it moved to YYvN majors with point releases (2022), as the
# repo records them: products/pluto/seeds (pluto_input_research.csv's version column,
# ignored_bbls_for_unit_count_test.csv), commit history ("update pluto version to 23v1.1",
# "refresh pluto for 23v2.1", "update pluto zoning far for 25v3.1") and other products' pinned
# PLUTO inputs (knownprojects: 25v1.1). Before 2021 PLUTO ran more majors a year (20v1..20v5+).
PLUTO_PUBLISHED = [
    "22v1",
    "22v2",
    "22v3",
    "22v3.1",
    "23v1",
    "23v1.1",
    "23v2",
    "23v2.1",
    "23v3",
    "23v3.1",
    "23v4",
    "24v1",
    "24v1.1",
    "24v2",
    "24v3",
    "24v3.1",
    "24v4",
    "25v1",
    "25v1.1",
    "25v2",
    "25v3",
    "25v3.1",
    "25v4",
    "26v1",
    "26v1.1",
    "26v2",
    "26v3",
]


@pytest.fixture
def pluto():
    return product_versions.versioning("pluto")


def test_pluto_declares_major_minor_four_majors_two_minors(pluto):
    assert pluto.scheme_name == "major_minor"
    assert pluto.cadence == Cadence(per_year=4, minors=2)


def test_pluto_published_versions_fit_its_scheme_and_cadence(pluto):
    assert pluto.outside_scheme(PLUTO_PUBLISHED) == []
    assert pluto.off_grid(PLUTO_PUBLISHED) == []
    # each in its quarter: vN in quarter N, minors in its second and third month
    for v in PLUTO_PUBLISHED:
        parsed = versions.MajorMinor.try_parse(v)
        assert parsed is not None
        assert pluto.cycle(v).quarter == parsed.major  # type: ignore[union-attr]
    # a patch of a grid version is valid: never off the grid; in its base version's cycle
    assert pluto.off_grid(["24v3.0.1", "23v2.1.1", "26v4.2.3"]) == []
    assert pluto.cycle("24v3.0.1") == pluto.cycle("24v3")
    # off the cadence (an extra minor, a fifth major) stays off, patched or not
    assert pluto.off_grid(["26v2.3", "26v5", "26v5.0.1", "26v2.3.1"]) == [
        "26v2.3",
        "26v2.3.1",
        "26v5",
        "26v5.0.1",
    ]


def test_pluto_grid(pluto):
    assert product_versions.expected_versions("pluto", [2026]) == [
        "26v1",
        "26v1.1",
        "26v1.2",
        "26v2",
        "26v2.1",
        "26v2.2",
        "26v3",
        "26v3.1",
        "26v3.2",
        "26v4",
        "26v4.1",
        "26v4.2",
    ]
    assert [pluto.cycle(v).label for v in pluto.expected_versions([2026])] == [  # type: ignore[union-attr]
        f"2026-{m:02d}" for m in range(1, 13)
    ]


def test_pluto_successors(pluto):
    assert [v.label for v in itertools.islice(pluto.successors("26v2"), 4)] == [
        "26v2.1",
        "26v2.2",
        "26v3",
        "26v3.1",
    ]
    assert pluto.next("26v4.2").label == "27v1"
    # off the grid: to the first grid version after it
    assert pluto.next("26v2.1.1").label == "26v2.2"
    assert pluto.next("26v2.3").label == "26v3"
    assert pluto.next("26v5").label == "27v1"


def test_pluto_grid_from_22v1(pluto):
    grid = pluto.grid(PLUTO_PUBLISHED, date(2026, 12, 8))
    # 22v1 .. 26v4.2, a version a month, then one ahead
    assert len(grid) == 5 * 12 + 1
    assert grid[:4] == ["22v1", "22v1.1", "22v1.2", "22v2"]
    assert grid[-3:] == ["26v4.1", "26v4.2", "27v1"]
    # every published version but the patches is on it
    assert set(PLUTO_PUBLISHED) <= set(grid)
    assert product_versions.grid("pluto", PLUTO_PUBLISHED, date(2026, 12, 8)) == grid


@pytest.mark.parametrize(
    "today, last",
    [
        (date(2026, 12, 7), "27v1"),  # today's is 26v4.2
        (date(2026, 4, 1), "26v2.1"),  # today's is 26v2
        (date(2026, 3, 31), "26v2"),  # today's is 26v1.2
    ],
)
def test_grid_runs_one_past_today(pluto, today, last):
    assert pluto.grid(["26v1"], today)[-1] == last


def test_grid_ahead(tmp_path):
    _metadata(
        tmp_path,
        "p",
        "version_scheme: major_minor\ncadence: {per_year: 4, minors: 2, ahead: 3}",
    )
    p = product_versions.declared(tmp_path)["p"]
    assert p.ahead == 3
    assert p.cadence.label == "4 a year, 2 minors each, 3 ahead"  # type: ignore[union-attr]
    assert p.grid(["26v4"], date(2026, 12, 7)) == [
        "26v4",
        "26v4.1",
        "26v4.2",
        "27v1",
        "27v1.1",
        "27v1.2",
    ]


def test_grid_edges(pluto):
    today = date(2026, 12, 7)
    # nothing published (or nothing in the scheme): no grid
    assert pluto.grid([], today) == []
    assert pluto.grid(["20261201", "test"], today) == []
    # the first in the scheme anchors it; a patch is never on it: a patch first starts the
    # grid at the version it patches
    assert pluto.grid(["20261201", "26v4.1.1"], today) == ["26v4.1", "26v4.2", "27v1"]
    assert pluto.grid(["26v4.1", "26v4.1.1", "26v4.1.2"], today) == [
        "26v4.1",
        "26v4.2",
        "27v1",
    ]
    # a first version past today counts toward `ahead`
    assert pluto.grid(["27v2"], today) == ["27v2"]
    # undeclared: no grid
    assert product_versions.ProductVersioning("x").grid(["26v1"], today) == []


def test_grid_needs_a_successor_rule(tmp_path):
    _metadata(tmp_path, "mm", "version_scheme: major_minor")
    with pytest.raises(ValueError, match="needs a cadence"):
        product_versions.declared(tmp_path)["mm"].grid(["26v1"], date(2026, 12, 7))


@pytest.mark.parametrize("ahead", [-1, 25, "two"])
def test_ahead_is_validated(ahead):
    with pytest.raises(ValidationError):
        Cadence.model_validate({"per_year": 4, "ahead": ahead})


def test_ahead_defaults_to_one():
    assert Cadence.model_validate("monthly").ahead == 1
    assert product_versions.ProductVersioning("x").ahead == 1


@pytest.mark.parametrize(
    "version, cycle",
    [
        ("26v2.1", "2026-05"),
        ("26v1", "2026-01"),
        ("26v4.2", "2026-12"),
        ("26v2.1.1", "2026-05"),
        ("26v5", None),  # 4 majors a year
        ("26v2.3", None),  # 2 minors each
    ],
)
def test_pluto_cycle(pluto, version, cycle):
    found = pluto.cycle(version)
    assert (found.label if found else None) == cycle


@pytest.mark.parametrize(
    "version, cycle",
    [("26Q2", "2026 Q2"), ("2026-12-01", "2026-12"), ("202605", "2026-05")],
)
def test_date_cycles(version, cycle):
    assert versions.parse(version).cycle().label == cycle  # type: ignore[union-attr]


def test_validate_version(pluto):
    pluto.validate("26v2.1.1")
    with pytest.raises(ValueError, match="'20261201' isn't a major_minor version"):
        pluto.validate("20261201")
    # undeclared: anything goes
    product_versions.ProductVersioning("no_scheme").validate("anything")
    assert product_versions.versioning("not_a_product").declared is False


@pytest.mark.parametrize(
    "cadence, expected",
    [
        ("monthly", Cadence(per_year=12)),
        ("quarterly", Cadence(per_year=4)),
        ({"per_year": 4, "minors": 2}, Cadence(per_year=4, minors=2)),
    ],
)
def test_cadence_shorthands(cadence, expected):
    assert Cadence.model_validate(cadence) == expected


@pytest.mark.parametrize(
    "cadence", ["weekly", {"per_year": 5}, {"per_year": 4, "minors": 3}]
)
def test_cadence_must_tile_the_year(cadence):
    with pytest.raises(ValidationError):
        Cadence.model_validate(cadence)


def _metadata(tmp_path, product: str, body: str):
    folder = tmp_path / "products" / product
    folder.mkdir(parents=True)
    (folder / "metadata.yml").write_text(
        f'id: {product}\n{body}\nattributes:\n  description: "Current version: {{{{ version }}}}"\n'
    )


def test_date_grids(tmp_path):
    _metadata(tmp_path, "monthly_dates", "version_scheme: date\ncadence: monthly")
    _metadata(tmp_path, "quarterly_dates", "version_scheme: date\ncadence: quarterly")
    _metadata(tmp_path, "no_cadence", "version_scheme: date")
    declared = product_versions.declared(tmp_path)
    assert declared["monthly_dates"].expected_versions([2026])[:2] == [
        "2026-01-01",
        "2026-02-01",
    ]
    assert declared["quarterly_dates"].expected_versions([2026]) == [
        "26Q1",
        "26Q2",
        "26Q3",
        "26Q4",
    ]
    assert declared["quarterly_dates"].grid(["26Q2"], date(2026, 12, 7)) == [
        "26Q2",
        "26Q3",
        "26Q4",
        "27Q1",
    ]
    assert declared["monthly_dates"].grid(["2026-10-01"], date(2026, 12, 7)) == [
        "2026-10-01",
        "2026-11-01",
        "2026-12-01",
        "2027-01-01",
    ]
    # a day date needs the cadence's rhythm
    with pytest.raises(ValueError, match="needs a cadence"):
        declared["no_cadence"].grid(["2026-12-01"], date(2026, 12, 7))
    assert declared["no_cadence"].expected_versions([2026]) == []
    assert declared["no_cadence"].off_grid(["2026-12-01"]) == []
    # a date version's patch is valid too; a mid-month date isn't on a monthly grid
    assert declared["quarterly_dates"].off_grid(["26Q2.1", "26Q3"]) == []
    assert declared["monthly_dates"].off_grid(["2026-10-01.2", "2026-10-15"]) == [
        "2026-10-15"
    ]
    assert declared["quarterly_dates"].grid(["26Q2.1"], date(2026, 12, 7))[0] == "26Q2"


def test_cadence_needs_a_scheme(tmp_path):
    _metadata(tmp_path, "p", "cadence: monthly")
    with pytest.raises(ValueError, match="a cadence needs a version_scheme"):
        product_versions.declared(tmp_path)


class _Published:
    """A publishing store: lists versions, no archive times."""

    def __init__(self, listed):
        self.listed = listed

    def list_versions(self, key):
        return self.listed


def test_freshest_published_uses_the_declared_scheme():
    published = _Published(["25v4", "26v1", "20261201"])
    # undeclared, a date and a major_minor version in the same year can't be told apart
    with pytest.raises(ValueError, match="several schemes"):
        dataset_versions.freshest(published, "not_a_product")
    e = dataset_versions.eligibility(published, "pluto")
    assert e.freshest == "26v1"
    assert e.declared
    assert set(e.skipped) == {"20261201"}
