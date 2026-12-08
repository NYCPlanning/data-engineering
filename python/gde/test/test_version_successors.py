"""Properties and examples of `Version.next` for DCP's schemes: Geosupport releases and the
capital budget. A successor is greater, parses back under its scheme, doesn't move to an earlier
cycle, and successors keep the order of the versions they follow."""

import itertools
import string
from datetime import date

import pytest
from hypothesis import given
from hypothesis import strategies as st

from dcpy.gde.versions import CapitalBudget, CapitalBudgetRelease, GeosupportRelease
from dcpy.lifecycle import product_versions, versions

# Two-digit years, with room for a 30-version chain below 99.
YEARS = st.integers(0, 80)

geosupport = st.builds(
    GeosupportRelease, year=YEARS, release=st.sampled_from(string.ascii_lowercase)
)
capital_budget = st.builds(
    CapitalBudget,
    year=YEARS,
    release=st.sampled_from(CapitalBudgetRelease),
    patch=st.integers(0, 3),
)
dcp_versions = st.one_of(geosupport, capital_budget)


@given(dcp_versions)
def test_next_is_greater(v):
    assert v.next() > v


@given(dcp_versions)
def test_next_parses_under_its_scheme(v):
    nxt = v.next()
    assert type(v).try_parse(nxt.label) == nxt


@given(dcp_versions)
def test_next_cycle_is_not_earlier(v):
    before, after = v.cycle(), v.next().cycle()
    if before is not None and after is not None:
        assert after >= before


@given(dcp_versions, st.integers(1, 30))
def test_a_chain_and_back_keeps_the_order(v, n):
    chain = [v, *itertools.islice(versions.successors(v), n)]
    for a, b in itertools.pairwise(chain):
        assert a < b and not b < a
    for b, a in itertools.pairwise(reversed(chain)):
        assert b > a
    assert sorted(reversed(chain)) == chain


@given(
    st.one_of(
        st.tuples(geosupport, geosupport), st.tuples(capital_budget, capital_budget)
    )
)
def test_next_keeps_the_order(pair):
    a, b = sorted(pair)
    assert a.next() <= b.next()


@pytest.mark.parametrize(
    "version, successors",
    [
        ("26a", ["26b", "26c", "26d", "27a"]),
        ("26e", ["27a"]),  # off the quarterly grid
        ("05d", ["06a"]),
        ("26prelim", ["26exec", "26adopt", "27prelim"]),
        ("26exec.2", ["26adopt"]),
        ("08adopt", ["09prelim"]),
    ],
)
def test_successor_examples(version, successors):
    found = itertools.islice(versions.successors(version), len(successors))
    assert [v.label for v in found] == successors


@pytest.mark.parametrize("version", ["99d", "99adopt"])
def test_no_successor_past_99(version):
    with pytest.raises(ValueError, match="no two-digit year"):
        versions.parse(version).next()


def test_cpdb_grid():
    cpdb = product_versions.versioning("cpdb")
    assert cpdb.scheme_name == "capital_budget"
    # no cadence needed: the scheme says prelim -> exec -> adopt
    assert cpdb.grid(["24adopt", "25exec.1", "not_a_version"], date(2026, 12, 8)) == [
        "24adopt",
        "25prelim",
        "25exec",
        "25adopt",
        "26prelim",
        "26exec",
        "26adopt",
        "27prelim",
    ]


def test_geosupport_grid():
    pv = product_versions.ProductVersioning("lion", "geosupport_release")
    assert pv.grid(["25c"], date(2026, 12, 8)) == [
        "25c",
        "25d",
        "26a",
        "26b",
        "26c",
        "26d",
        "27a",
    ]
