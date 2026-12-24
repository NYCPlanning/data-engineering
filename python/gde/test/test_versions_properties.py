"""Generated tests for DCP's version schemes (capital budget, Geosupport releases) alongside
lifecycle's: labels round trip through their scheme and through parse(), the order never
contradicts itself across schemes, and freshest only picks an eligible version. Successor
properties are in test_version_successors.py."""

import itertools
import string
from datetime import date

from hypothesis import assume, given
from hypothesis import strategies as st

from dcpy.gde.versions import CapitalBudget, CapitalBudgetRelease, GeosupportRelease
from dcpy.lifecycle import product_versions, versions
from dcpy.lifecycle.versions import Date, DateVersionFormat, MajorMinor, SchoolYear

capital_budget = st.builds(
    CapitalBudget,
    year=st.integers(0, 99),
    release=st.sampled_from(CapitalBudgetRelease),
    patch=st.integers(0, 30),
)
geosupport = st.builds(
    GeosupportRelease,
    year=st.integers(0, 99),
    release=st.sampled_from(string.ascii_lowercase),
)
dcp_versions = st.one_of(capital_budget, geosupport)

# lifecycle's schemes, to compare DCP's against
others = st.one_of(
    st.builds(
        MajorMinor,
        year=st.integers(0, 99),
        major=st.integers(0, 12),
        minor=st.integers(0, 3),
    ),
    st.builds(
        Date,
        st.dates(date(2000, 1, 1), date(2099, 12, 31)),
        st.just(DateVersionFormat.date),
    ),
    st.builds(SchoolYear, st.integers(2000, 2099)),
)
any_version = st.one_of(dcp_versions, others)


@given(dcp_versions)
def test_label_round_trips(v):
    assert type(v).try_parse(v.label) == v
    # DCP's schemes don't overlap lifecycle's: parse() finds them in any order
    assert versions.parse(v.label) == v


@given(
    st.one_of(
        st.from_regex(r"\A\d{2}(adopt|exec|prelim)(\.\d{1,3})?\Z"),
        st.from_regex(r"\A\d{2}[a-zA-Z]\Z"),
        st.text(max_size=12),
    )
)
def test_try_parse_never_raises_and_is_stable(s):
    for registered in versions.schemes():
        if (v := registered.scheme.try_parse(s)) is not None:
            assert registered.scheme.try_parse(v.label) == v


def _compare(a, b):
    try:
        return a < b, a > b, a == b
    except (TypeError, ValueError):
        return None


@given(any_version, any_version)
def test_order_never_contradicts_itself(a, b):
    ab, ba = _compare(a, b), _compare(b, a)
    assert (ab is None) == (ba is None)
    if ab is None or ba is None:
        return
    lt, gt, eq = ab
    assert [lt, gt, eq].count(True) == 1
    assert ba == (gt, lt, eq)


@given(any_version, any_version, any_version)
def test_order_is_transitive(a, b, c):
    if None in (_compare(a, b), _compare(b, c), _compare(a, c)):
        return
    if a < b and b < c:
        assert a < c


@given(st.lists(dcp_versions.map(lambda v: v.label), min_size=1, max_size=8))
def test_freshest_is_eligible_and_highest(vs):
    try:
        e = versions.eligibility(vs)
    except ValueError:
        assume(False)
        raise
    top = e.freshest
    assert top in e.eligible and top not in e.skipped
    assert all(not p > e.eligible[top] for p in e.eligible.values())


@given(
    st.sampled_from(["capital_budget", "geosupport_release"]),
    # below 99, whose last release has no successor with a two-digit year
    st.lists(
        dcp_versions.filter(lambda v: v.year <= 80).map(lambda v: v.label),
        min_size=1,
        max_size=4,
    ),
    st.dates(date(2000, 1, 1), date(2080, 12, 31)),
)
def test_grid_is_in_the_scheme_and_strictly_increasing(scheme_name, published, today):
    pv = product_versions.ProductVersioning("p", scheme_name)
    assume(any(pv.in_scheme(v) for v in published))
    grid = [pv.parse(v) for v in pv.grid(published, today)]
    assert all(type(v) is pv.scheme and not v.is_patch for v in grid)
    for a, b in itertools.pairwise(grid):
        assert a < b and pv.next(a) == b
