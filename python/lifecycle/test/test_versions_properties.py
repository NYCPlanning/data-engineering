"""Generated tests for lifecycle's version schemes (MajorMinor, Date, SchoolYear): labels round
trip through each scheme's parser, the order never contradicts itself, `freshest` and `latest`
only ever pick an eligible version, and a product's grid is in its scheme and strictly
increasing. Successor properties are in test_version_successors.py."""

import itertools
from datetime import date, datetime, timedelta, timezone

import pytest
from hypothesis import assume, given
from hypothesis import strategies as st

from dcpy.lifecycle import product_versions, versions
from dcpy.lifecycle.versions import Date, DateVersionFormat, MajorMinor, SchoolYear
from dcpy.product_metadata.models.metadata.org import Cadence

CADENCES = st.sampled_from(
    [
        Cadence(per_year=p, minors=m)
        for p in range(1, 13)
        for m in range(0, 12)
        if 12 % (p * (m + 1)) == 0
    ]
)
DAY_CADENCES = st.sampled_from([Cadence(per_year=p) for p in (1, 2, 3, 4, 6, 12)])

major_minors = st.builds(
    MajorMinor,
    year=st.integers(0, 99),
    major=st.integers(0, 30),
    minor=st.integers(0, 30),
    patch=st.integers(0, 30),
)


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


@st.composite
def date_versions(draw, formats=tuple(DateVersionFormat)):
    fmt = draw(st.sampled_from(formats))
    # a quarter's label has a two-digit year: 2000-2099
    days = (
        st.dates(date(2000, 1, 1), date(2099, 12, 31))
        if fmt == DateVersionFormat.quarter
        else st.dates(date(1, 1, 1))
    )
    return _date_version(fmt, draw(days), draw(st.integers(0, 30)))


school_years = st.builds(SchoolYear, st.integers(1000, 9998), st.booleans())
any_version = st.one_of(major_minors, date_versions(), school_years)


# Round trips


@given(any_version)
def test_label_round_trips_through_its_scheme(v):
    scheme = type(v)
    assert scheme.try_parse(v.label) == v
    assert versions.registered_scheme(versions.scheme_name(scheme)) is scheme


@given(st.one_of(major_minors, date_versions()))
def test_parse_reads_a_label_back(v):
    """Without a declared scheme, parse() reads MajorMinor and Date labels back as themselves.
    (Not every SchoolYear: 2011-12 is a month first.)"""
    assert versions.parse(v.label) == v


# strings in each scheme's shape, including ones that aren't real versions (24Q5, 20241399)
version_like = st.one_of(
    st.from_regex(r"\A\d{2}v\d{1,3}(\.\d{1,3}){0,2}\Z"),
    st.from_regex(r"\AFY\d{4}\Z"),
    st.from_regex(r"\A\d{2}Q\d(\.\d{1,3})?\Z"),
    st.from_regex(r"\A\d{4}-\d{2}(-\d{2})?(\.\d{1,3})?\Z"),
    st.from_regex(r"\A\d{4}(\d{2}){0,2}\Z"),
    st.from_regex(r"\A\d{8}\.\d{1,3}\Z"),
    st.from_regex(r"\A\d{4}-\d{2}(\d{2})?\Z"),
)


@given(st.one_of(version_like, st.text(max_size=20)))
def test_try_parse_never_raises(s):
    """A string that isn't a scheme's version is None, never an error, so parse() can go on
    to the next scheme."""
    for scheme in versions.DEFAULT_SCHEMES:
        parsed = scheme.try_parse(s)
        assert parsed is None or isinstance(parsed, scheme)


@given(version_like)
def test_a_parsed_label_is_stable(s):
    """Parsing normalizes (26v2.0 -> 26v2, 24Q1.0 -> 24Q1); the normal form parses back to
    the same version and label."""
    for scheme in versions.DEFAULT_SCHEMES:
        if (v := scheme.try_parse(s)) is not None:
            again = scheme.try_parse(v.label)
            assert again == v and again.label == v.label


# Order


def _compare(
    a: versions.Version, b: versions.Version
) -> tuple[bool, bool, bool] | None:
    """(a < b, a > b, a == b), or None when the two can't be compared (different schemes in
    the same year, or schemes with no shared order)."""
    try:
        return a < b, a > b, a == b
    except (TypeError, ValueError):
        return None


@given(any_version, any_version)
def test_order_never_contradicts_itself(a, b):
    ab, ba = _compare(a, b), _compare(b, a)
    # comparable one way round is comparable the other
    assert (ab is None) == (ba is None)
    if ab is None or ba is None:
        return
    lt, gt, eq = ab
    assert [lt, gt, eq].count(True) == 1
    assert ba == (gt, lt, eq)


@given(any_version, any_version, any_version)
def test_order_is_transitive(a, b, c):
    if _compare(a, b) is None or _compare(b, c) is None or _compare(a, c) is None:
        return
    if a < b and b < c:
        assert a < c
    if a <= b and b <= c:
        assert a <= c


@given(st.lists(st.one_of(major_minors, date_versions()), min_size=1, max_size=8))
def test_sorting_within_a_scheme_is_order_independent(vs):
    for scheme in (MajorMinor, Date):
        same = [v for v in vs if isinstance(v, scheme)]
        ordered = sorted(same)
        assert sorted(reversed(same)) == ordered
        assert all(a <= b for a, b in itertools.pairwise(ordered))


# Freshest and latest

# version strings a dataset might have archived: each scheme's labels, and junk
archived_strings = st.one_of(
    major_minors.map(lambda v: v.label),
    date_versions().map(lambda v: v.label),
    school_years.map(lambda v: v.label),
    st.text(max_size=8),
)
_times = st.datetimes(
    datetime(2020, 1, 1), datetime(2030, 1, 1), timezones=st.just(timezone.utc)
)


@st.composite
def archives(draw):
    """(versions, archive times or None)"""
    vs = draw(st.lists(archived_strings, min_size=1, max_size=8, unique=True))
    if not draw(st.booleans()):
        return vs, None
    return vs, {v: draw(st.one_of(st.none(), _times)) for v in vs}


def _eligibility(vs, times, scheme=None) -> versions.Eligibility:
    try:
        return versions.eligibility(vs, archived=times, scheme=scheme)
    except ValueError:
        # nothing eligible, or no way to tell which scheme to compare in
        assume(False)
        raise


@given(archives())
def test_freshest_is_eligible_and_highest(case):
    vs, times = case
    e = _eligibility(vs, times)
    assert set(e.eligible) | set(e.skipped) == set(vs)
    assert not set(e.eligible) & set(e.skipped)
    assert all(isinstance(p, e.scheme) for p in e.eligible.values())

    top = e.freshest
    assert top in e.eligible and top not in e.skipped
    assert all(not p > e.eligible[top] for p in e.eligible.values())
    assert versions.freshest(vs, archived=times) == top


@given(archives())
def test_latest_is_the_last_archived_eligible_version(case):
    vs, times = case
    e = _eligibility(vs, times)
    found = e.latest
    eligible_times = {
        v: t for v, t in (e.archived or {}).items() if v in e.eligible and t
    }
    if not eligible_times:
        assert found is None
        return
    assert found in e.eligible and found not in e.skipped
    assert eligible_times[found] == max(eligible_times.values())


@given(archives())
def test_the_scheme_is_that_of_the_last_archived_version(case):
    """Versions in several schemes compare in the scheme of the most recently archived one
    that parses."""
    vs, times = case
    e = _eligibility(vs, times)
    parseable = {
        v: t
        for v, t in (times or {}).items()
        if t is not None and any(s.try_parse(v) for s in versions.DEFAULT_SCHEMES)
    }
    if parseable:
        newest = max(parseable, key=lambda v: parseable[v])
        newest_time = parseable[newest]
        # ties in archive time can go either way
        tied = [v for v, t in parseable.items() if t == newest_time]
        assert any(isinstance(versions.parse(v), e.scheme) for v in tied)


@given(archives(), st.sampled_from(["major_minor", "date", "school_year"]))
def test_a_declared_scheme_decides_eligibility(case, scheme_name):
    vs, times = case
    scheme = versions.registered_scheme(scheme_name)
    in_scheme = {v for v in vs if scheme.try_parse(v) is not None}
    assume(in_scheme)
    e = versions.eligibility(vs, archived=times, scheme=scheme_name)
    assert set(e.eligible) == in_scheme
    assert e.freshest in in_scheme


@given(archives(), st.lists(st.text(max_size=8), max_size=3))
def test_junk_never_changes_freshest(case, junk):
    vs, times = case
    junk = [
        j
        for j in junk
        if j not in vs and all(s.try_parse(j) is None for s in versions.DEFAULT_SCHEMES)
    ]
    before = _eligibility(vs, times).freshest
    with_junk = vs + junk
    junk_times = None if times is None else times | {j: None for j in junk}
    assert versions.freshest(with_junk, archived=junk_times) == before


def test_freshest_and_latest_examples():
    t = datetime(2026, 1, 1, tzinfo=timezone.utc)
    archived = {
        "25v1": t,
        "25v3": t + timedelta(days=1),
        "25v2": t + timedelta(days=2),
        "20240101": t - timedelta(days=9),
        "junk": t + timedelta(days=3),
    }
    assert versions.freshest(archived, archived=archived) == "25v3"
    assert versions.latest(archived) == "25v2"


# The grid


@st.composite
def versionings(draw):
    """(ProductVersioning, published versions): a scheme with the cadences it accepts."""
    match draw(st.sampled_from(["major_minor", "span_date", "day_date", "school"])):
        case "major_minor":
            pv = product_versions.ProductVersioning("p", "major_minor", draw(CADENCES))
            published = st.builds(
                MajorMinor,
                year=st.integers(0, 60),
                major=st.integers(0, 13),
                minor=st.integers(0, 12),
                patch=st.integers(0, 3),
            )
        case "span_date":
            pv = product_versions.ProductVersioning("p", "date")
            published = date_versions(
                (
                    DateVersionFormat.quarter,
                    DateVersionFormat.month,
                    DateVersionFormat.compact_month,
                    DateVersionFormat.year,
                    DateVersionFormat.fiscal_year,
                )
            ).filter(lambda v: v.date.year >= 2000)
        case "day_date":
            pv = product_versions.ProductVersioning("p", "date", draw(DAY_CADENCES))
            published = date_versions(
                (DateVersionFormat.date, DateVersionFormat.compact_date)
            ).filter(lambda v: v.date.year >= 2000)
        case _:
            pv = product_versions.ProductVersioning("p", "school_year")
            published = st.builds(SchoolYear, st.integers(2000, 2060), st.booleans())
    labels = draw(st.lists(published.map(lambda v: v.label), min_size=1, max_size=4))
    return pv, labels


@given(versionings(), st.dates(date(2000, 1, 1), date(2062, 12, 31)))
def test_grid_is_in_the_scheme_and_strictly_increasing(case, today):
    pv, published = case
    grid = pv.grid(published, today)
    assert grid
    parsed = [pv.parse(v) for v in grid]
    assert all(type(p) is pv.scheme for p in parsed)
    assert not any(p.is_patch for p in parsed)
    assert parsed[0] == min(pv.parse(v) for v in published).base
    for a, b in itertools.pairwise(parsed):
        assert a < b
        assert pv.next(a) == b
    # it runs through today's cycle, and `ahead` past it
    upcoming = [p for p in parsed if pv._start(p) > today]
    assert len(upcoming) == max(pv.ahead, int(pv._start(parsed[0]) > today))


@given(st.integers(2000, 2099), CADENCES)
def test_major_minor_year_grid_is_on_the_grid(year, cadence):
    pv = product_versions.ProductVersioning("p", "major_minor", cadence)
    expected = pv.expected_versions([year])
    assert len(expected) == cadence.releases_per_year
    parsed = [pv.parse(v) for v in expected]
    for a, b in itertools.pairwise(parsed):
        assert a < b and pv.next(a) == b
    assert all(pv.on_grid(v) for v in expected)
    assert pv.off_grid(expected) == []
    # the cycles tile the year
    cycles = [pv.cycle(p) for p in parsed]
    assert cycles[0].start == date(year, 1, 1)
    for a, b in itertools.pairwise(cycles):
        assert a.end == b.start
    assert cycles[-1].end == date(year + 1, 1, 1)


@given(st.integers(2000, 2099), st.sampled_from(["monthly", "quarterly"]))
def test_date_year_grid_is_on_the_grid(year, cadence):
    pv = product_versions.ProductVersioning(
        "p", "date", Cadence.model_validate(cadence)
    )
    expected = pv.expected_versions([year])
    parsed = [pv.parse(v) for v in expected]
    assert all(isinstance(p, Date) for p in parsed)
    for a, b in itertools.pairwise(parsed):
        assert a < b and pv.next(a) == b
    assert all(pv.on_grid(v) for v in expected)


@pytest.mark.parametrize("bad", ["24Q0", "24Q5", "24Q9.1", "0000", "FY0000"])
def test_impossible_dates_are_not_date_versions(bad):
    assert Date.try_parse(bad) is None
