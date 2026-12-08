"""Properties of `Version.next` for lifecycle's schemes (MajorMinor, Date, SchoolYear): a
successor is greater, parses back under its scheme, doesn't move to an earlier cycle, and
successors keep the order of the versions they follow."""

import dataclasses
import itertools
from datetime import date

import pytest
from hypothesis import given
from hypothesis import strategies as st

from dcpy.lifecycle import product_versions, versions
from dcpy.lifecycle.versions import Date, DateVersionFormat, MajorMinor, SchoolYear
from dcpy.product_metadata.models.metadata.org import Cadence

# Two-digit years, with room for a 30-version chain below 99 (99v4 has no successor).
YEARS = st.integers(0, 60)

# every cadence that tiles the year
CADENCES = st.sampled_from(
    [
        Cadence(per_year=p, minors=m)
        for p in range(1, 13)
        for m in range(0, 12)
        if 12 % (p * (m + 1)) == 0
    ]
)
# a day date's rhythm: whole releases, no minors
DAY_CADENCES = st.sampled_from([Cadence(per_year=p) for p in (1, 2, 3, 4, 6, 12)])

major_minors = st.builds(
    MajorMinor,
    year=YEARS,
    major=st.integers(0, 13),
    minor=st.integers(0, 12),
    patch=st.integers(0, 3),
)
_days = st.dates(date(2000, 1, 1), date(2097, 12, 31))


def _first_of(d: date, months: int) -> date:
    return d.replace(month=(d.month - 1) // months * months + 1, day=1)


def _date_version(fmt: DateVersionFormat, d: date, patch: int) -> Date:
    """A Date as its format would parse: quarters, months and years start their span, and
    only some formats carry a patch."""
    match fmt:
        case DateVersionFormat.quarter:
            return Date(_first_of(d, 3), fmt, patch)
        case DateVersionFormat.month:
            return Date(_first_of(d, 1), fmt, patch)
        case DateVersionFormat.compact_month:
            return Date(_first_of(d, 1), fmt)
        case DateVersionFormat.year | DateVersionFormat.fiscal_year:
            return Date(_first_of(d, 12), fmt)
        case _:
            return Date(d, fmt, patch)


def _dates(formats: list[DateVersionFormat]):
    return st.builds(_date_version, st.sampled_from(formats), _days, st.integers(0, 3))


SPAN_FORMATS = [
    DateVersionFormat.quarter,
    DateVersionFormat.month,
    DateVersionFormat.compact_month,
    DateVersionFormat.year,
    DateVersionFormat.fiscal_year,
]
DAY_FORMATS = [DateVersionFormat.date, DateVersionFormat.compact_date]

# (version, cadence it's stepped with): every scheme and the cadences it accepts
stepped = st.one_of(
    st.tuples(major_minors, CADENCES),
    st.tuples(_dates(SPAN_FORMATS), st.none()),
    st.tuples(_dates(DAY_FORMATS), DAY_CADENCES),
    st.tuples(st.builds(SchoolYear, st.integers(1900, 2900), st.booleans()), st.none()),
)


def _cycle(v: versions.Version, cadence: Cadence | None) -> versions.Cycle | None:
    if isinstance(v, MajorMinor):
        return product_versions.ProductVersioning("p", "major_minor", cadence).cycle(v)
    return v.cycle()


@given(stepped)
def test_next_is_greater(case):
    v, cadence = case
    assert v.next(cadence) > v


@given(stepped)
def test_next_parses_under_its_scheme(case):
    v, cadence = case
    nxt = v.next(cadence)
    assert type(v).try_parse(nxt.label) == nxt
    assert nxt.label != v.label


@given(stepped)
def test_next_cycle_is_not_earlier(case):
    v, cadence = case
    before, after = _cycle(v, cadence), _cycle(v.next(cadence), cadence)
    if before is not None and after is not None:
        assert after >= before


@given(stepped, st.integers(1, 30))
def test_a_chain_and_back_keeps_the_order(case, n):
    v, cadence = case
    chain = [v, *itertools.islice(versions.successors(v, cadence), n)]
    # read forwards each is below the next; read backwards each is above the one before
    for a, b in itertools.pairwise(chain):
        assert a < b and not b < a and a != b
    for b, a in itertools.pairwise(reversed(chain)):
        assert b > a
    assert sorted(reversed(chain)) == chain


@given(st.tuples(major_minors, major_minors), CADENCES)
def test_next_keeps_major_minor_order(pair, cadence):
    a, b = sorted(pair)
    assert a.next(cadence) <= b.next(cadence)


@given(st.sampled_from(SPAN_FORMATS + DAY_FORMATS), _days, _days, DAY_CADENCES)
def test_next_keeps_date_order(fmt, d1, d2, cadence):
    a, b = sorted([_date_version(fmt, d1, 0), _date_version(fmt, d2, 0)])
    step = cadence if fmt in DAY_FORMATS else None
    assert a.next(step) <= b.next(step)


@given(stepped)
def test_on_grid_successors_stay_on_grid(case):
    """From a grid version, the chain is the year grid's order (for cadence-bound schemes)."""
    v, cadence = case
    if not isinstance(v, MajorMinor):
        return
    pv = product_versions.ProductVersioning("p", "major_minor", cadence)
    on_grid = MajorMinor(year=v.year, major=1)
    year = [
        on_grid,
        *itertools.islice(pv.successors(on_grid), cadence.releases_per_year),
    ]
    assert year[:-1] == pv.year_grid(on_grid.calendar_year)
    assert year[-1] == MajorMinor(year=v.year + 1, major=1)


@pytest.mark.parametrize(
    "version, cadence, successors",
    [
        ("26v2", Cadence(per_year=4, minors=2), ["26v2.1", "26v2.2", "26v3"]),
        ("26v4.1", Cadence(per_year=4, minors=2), ["26v4.2", "27v1", "27v1.1"]),
        ("26v1", Cadence(per_year=2), ["26v2", "27v1"]),
        ("26Q3", None, ["26Q4", "27Q1"]),
        ("26Q3.2", None, ["26Q4"]),
        ("2026-11", None, ["2026-12", "2027-01"]),
        ("202611", None, ["202612", "202701"]),
        ("FY2026", None, ["FY2027"]),
        ("2026-11-01", Cadence(per_year=12), ["2026-12-01", "2027-01-01"]),
        ("2026-11-14", Cadence(per_year=4), ["2027-01-01", "2027-04-01"]),
        ("20261101", Cadence(per_year=12), ["20261201"]),
        ("2025-26", None, ["2026-27"]),
    ],
)
def test_successor_examples(version, cadence, successors):
    found = itertools.islice(versions.successors(version, cadence), len(successors))
    assert [v.label for v in found] == successors


@pytest.mark.parametrize(
    "version, cadence, error",
    [
        ("26v1", None, "needs a cadence"),
        ("2026-11-01", None, "needs a cadence"),
        ("2026-11", Cadence(per_year=4), "can't be released every 3 month"),
        ("26Q1", Cadence(per_year=12), "can't be released every 1 month"),
        ("99v4", Cadence(per_year=4), "no two-digit year"),
    ],
)
def test_no_successor(version, cadence, error):
    with pytest.raises(ValueError, match=error):
        versions.parse(version).next(cadence)


@given(YEARS, CADENCES, st.integers(1, 5), st.data())
def test_patch_of_a_grid_version_is_valid(year, cadence, patch, data):
    """A patch isn't generated on the grid, but a patch of a grid version is never off it."""
    pv = product_versions.ProductVersioning("p", "major_minor", cadence)
    grid_version = data.draw(st.sampled_from(pv.year_grid(2000 + year)))
    patched = dataclasses.replace(grid_version, patch=patch)
    assert patched.is_patch and patched.base == grid_version
    assert pv.on_grid(patched.label)
    assert pv.off_grid([grid_version.label, patched.label]) == []


@given(st.lists(major_minors, min_size=1, max_size=5), CADENCES)
def test_grid_has_no_patches(published, cadence):
    pv = product_versions.ProductVersioning("p", "major_minor", cadence)
    grid = pv.grid([v.label for v in published], date(2063, 1, 1))
    assert grid[0] == min(published).base.label
    assert not any(versions.parse(v).is_patch for v in grid)
