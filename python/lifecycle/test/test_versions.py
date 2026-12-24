from datetime import date, datetime, timedelta, timezone
from unittest import TestCase

import pytest

from dcpy.lifecycle import versions


class TestVersions(TestCase):
    def test_parsing_valid_versions(self):
        for version, parsed in [
            ["23v2", versions.MajorMinor(year=23, major=2)],
            ["23v2.11", versions.MajorMinor(year=23, major=2, minor=11)],
            ["24v34.56", versions.MajorMinor(year=24, major=34, minor=56)],
            [
                "2020-03-28",
                versions.Date(
                    date=date(2020, 3, 28),
                    format=versions.DateVersionFormat.date,
                ),
            ],
            [
                "23Q4",
                versions.Date(
                    date=date(2023, 10, 1),
                    format=versions.DateVersionFormat.quarter,
                ),
            ],
            [
                "FY2020",
                versions.Date(
                    date=date(2020, 1, 1),
                    format=versions.DateVersionFormat.fiscal_year,
                ),
            ],
        ]:
            self.assertEqual(parsed, versions.parse(version))

    def test_parsing_invalid_version(self):
        with self.assertRaises(Exception):
            versions.parse("23v")
        with self.assertRaises(Exception):
            versions.parse("2v12")
        with self.assertRaises(Exception):
            versions.parse("FY26")
        with self.assertRaises(Exception):
            versions.parse("20231312")  # no 13th month
        with self.assertRaises(Exception):
            versions.parse("24prelim")  # not a lifecycle scheme; see dcpy-gde

    def test_sort_valid_versions(self):
        for version_list, sorted_list in [
            [
                [
                    "23v2",
                    "23v1",
                    "22v3.1",
                    "22v3",
                ],
                [
                    "22v3",
                    "22v3.1",
                    "23v1",
                    "23v2",
                ],
            ],
            [
                [
                    "23Q4",
                    "2023-10-02",
                    "2023-11-02",
                    "25v3",
                    "21v1",
                    "2023-11",
                    "2023-02-05",
                    "2024-01-01",
                    "23Q2",
                ],
                [
                    "21v1",
                    "2023-02-05",
                    "23Q2",
                    "23Q4",
                    "2023-10-02",
                    "2023-11",
                    "2023-11-02",
                    "2024-01-01",
                    "25v3",
                ],
            ],
        ]:
            parsed_and_sorted = sorted([versions.parse(v) for v in version_list])
            labels = [v.label for v in parsed_and_sorted]
            self.assertEqual(sorted_list, labels)

    def test_sort_invalid_versions(self):
        with self.assertRaises(ValueError):
            [
                versions.Date(
                    date(2024, 1, 1), format=versions.DateVersionFormat.quarter
                ),
                versions.MajorMinor(year=24, major=2),
            ].sort()
        with self.assertRaises(TypeError):
            [
                versions.Date(
                    date(2024, 1, 1), format=versions.DateVersionFormat.quarter
                ),
                "2024-01-01",
            ].sort()

    def test_is_newer_valid_versions(self):
        for version_1, version_2, bool_expected in [
            ["23v2", "22v3.4", True],
            ["FY2019", "FY2020", False],
            ["23Q1", "23Q2", False],
            ["23v2.0.1", "23v2", True],
            ["23Q1.1", "23Q1", True],
            ["2023-01-01", "2023-08-01", False],
            ["23Q2", "2023-01-01", True],
        ]:
            self.assertEqual(bool_expected, versions.is_newer(version_1, version_2))

    def test_is_newer_invalid_versions(self):
        with self.assertRaises(ValueError):
            versions.is_newer("23v2", "23Q2")
        with self.assertRaises(ValueError):
            versions.is_newer("", "2023-08-01")

    def test_bumping_versions(self):
        for bumped_part, bump_by, v, v_expected in [
            ["major", None, "23v2", "23v3"],
            ["major", None, "23v2.1", "23v3"],
            ["minor", None, "23v2", "23v2.1"],
            ["minor", None, "23v2.1", "23v2.2"],
            [None, 1, "FY2020", "FY2021"],
            [None, 1, "23Q1", "23Q2"],
            [None, 2, "23Q4", "24Q2"],
            [None, 7, "23Q2", "25Q1"],
            [None, 7, "2023-01", "2023-08"],
            [None, 1, "2023-12", "2024-01"],
            ["patch", 1, "23v2", "23v2.0.1"],
            ["patch", 1, "23v2.1", "23v2.1.1"],
            ["patch", 1, "2023-01", "2023-01.1"],
            ["patch", 1, "2023-01.2", "2023-01.3"],
            ["patch", 1, "2023-01-01", "2023-01-01.1"],
            ["patch", 2, "23Q2.1", "23Q2.3"],
            ["major", None, "23v2.0.1", "23v3"],
            ["minor", None, "23v2.2.1", "23v2.3"],
            [None, 2, "23Q4.1", "24Q2"],
        ]:
            self.assertEqual(v_expected, versions.bump(v, bumped_part, bump_by).label)

    def test_bumping_versions_errors(self):
        with self.assertRaises(NotImplementedError):
            versions.bump("2023-01-01")

        with self.assertRaises(ValueError):
            versions.bump(versions.Date(date(2023, 1, 1), format="unsupported"))

        with self.assertRaises(ValueError):
            versions.bump(
                versions.Date(
                    date(2023, 1, 1), format=versions.DateVersionFormat.fiscal_year
                ),
                bump_type=versions.VersionSubType.major,
            )

        class UnsupportedVersion:
            pass

        with self.assertRaises(ValueError):
            versions.bump(UnsupportedVersion())

    def test_group_versions_by_base(self):
        for version, versions_list, expected_output in [
            [
                "24v3",
                ["24v3.0.2", "24v3", "24v3.0.1", "24v3.1", "24Q1"],
                ["24v3", "24v3.0.1", "24v3.0.2"],
            ],
            ["24v4", ["24v3", "24v3.0.1", "24v3.1", "24Q1", "24v4"], ["24v4"]],
            ["24v3", ["23v2"], []],
        ]:
            self.assertEqual(
                expected_output, versions.group_versions_by_base(version, versions_list)
            )

    def test_parse_draft_version_valid_versions(self):
        for draft_version, expected_draft_num, expected_draft_summary in [
            ["1-start", 1, "start"],
            ["1", 1, ""],
            ["123", 123, ""],
            ["2-fix-something", 2, "fix-something"],
            ["3-Not Sure What This Fix Is", 3, "Not Sure What This Fix Is"],
        ]:
            self.assertEqual(
                versions.parse_draft_version(draft_version).revision_num,
                expected_draft_num,
            )
            self.assertEqual(
                versions.parse_draft_version(draft_version).revision_summary,
                expected_draft_summary,
            )

    def test_parse_draft_version_invalid_versions(self):
        with self.assertRaises(ValueError):
            versions.parse_draft_version("InvalidFormat")
        with self.assertRaises(ValueError):
            versions.parse_draft_version("1.something")
        with self.assertRaises(ValueError):
            versions.parse_draft_version("-2-something")
        with self.assertRaises(ValueError):
            versions.parse_draft_version(
                "3-this-draft-version-format-cannot-be-longer-than-defined-max-length"
            )


@pytest.fixture
def no_schemes():
    versions.clear_schemes()
    yield
    versions.clear_schemes()


def test_default_schemes_when_none_registered(no_schemes):
    assert [s.scheme for s in versions.schemes()] == list(versions.DEFAULT_SCHEMES)
    assert [s.path for s in versions.schemes()] == [
        "dcpy.lifecycle.versions:MajorMinor",
        "dcpy.lifecycle.versions:Date",
        "dcpy.lifecycle.versions:SchoolYear",
    ]
    assert all(s.origin is None for s in versions.schemes())


class Calver(versions.Version):
    """A made-up scheme: `cal-2024`."""

    def __init__(self, year: int):
        self.year = year

    @classmethod
    def try_parse(cls, v: str):
        return Calver(int(v[4:])) if v.startswith("cal-") else None

    @property
    def label(self) -> str:
        return f"cal-{self.year}"

    def bump(self, bump_type, bump_by):
        return Calver(self.year + bump_by)

    def __lt__(self, other):
        return self.year < other.year

    def __eq__(self, other):
        return isinstance(other, Calver) and self.year == other.year


def test_registered_schemes_in_order(no_schemes):
    versions.register_scheme(versions.Date, origin="a")
    versions.register_scheme(Calver, origin="b")
    versions.register_scheme(versions.Date, origin="b")  # again: no change
    registered = versions.schemes()
    assert [(s.scheme, s.origin) for s in registered] == [
        (versions.Date, "a"),
        (Calver, "b"),
    ]
    assert versions.parse("cal-2024") == Calver(2024)
    assert versions.bump("cal-2024").label == "cal-2025"
    assert versions.parse("2024-01-01").label == "2024-01-01"
    with pytest.raises(ValueError, match=r"any version scheme \(Date, Calver\)"):
        versions.parse("24v1")  # MajorMinor isn't registered


def test_register_scheme_needs_a_version_class(no_schemes):
    with pytest.raises(TypeError, match="isn't a Version subclass"):
        versions.register_scheme(versions.parse)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "version, expected",
    [
        ("20231212", (date(2023, 12, 12), versions.DateVersionFormat.compact_date, 0)),
        (
            "20231212.2",
            (date(2023, 12, 12), versions.DateVersionFormat.compact_date, 2),
        ),
        ("202312", (date(2023, 12, 1), versions.DateVersionFormat.compact_month, 0)),
        ("2023", (date(2023, 1, 1), versions.DateVersionFormat.year, 0)),
    ],
)
def test_parse_compact_dates(version, expected):
    parsed = versions.parse(version)
    assert isinstance(parsed, versions.Date)
    assert (parsed.date, parsed.format, parsed.patch) == expected
    assert parsed.label == version


def _times(*versions_in_archive_order: str) -> dict[str, datetime]:
    """Archive times, one day apart, in the order given."""
    return {
        v: datetime(2020, 1, 1, tzinfo=timezone.utc) + timedelta(days=i)
        for i, v in enumerate(versions_in_archive_order)
    }


class TestFreshest:
    def test_highest_by_version_order_not_listing_or_string_order(self):
        assert versions.freshest(["23v9", "24v10", "24v9"]) == "24v10"
        assert versions.freshest(["20240105", "2023", "20231231"]) == "20240105"

    def test_returns_the_string_as_archived(self):
        # Date labels differ by format; the version is the folder name, not a relabel.
        assert versions.freshest(["2024-01-05", "20240104"]) == "2024-01-05"

    def test_unparseable_versions_are_skipped_with_a_warning(self, caplog):
        junk = ["test", "$VERSION", "dcp_thing_internal", "2024_draft_5", "23v1_1"]
        assert versions.freshest(["20240105", *junk], key="ds") == "20240105"
        assert "Freshest version of ds: skipping" in caplog.text
        assert "test (doesn't parse" in caplog.text

    def test_most_recently_archived_unparseable_is_skipped_too(self):
        # Replaces the error #3082 raised: an unparseable version is never eligible.
        assert (
            versions.freshest(["20240105", "test"], archived=_times("20240105", "test"))
            == "20240105"
        )

    def test_archive_times_are_only_read_when_schemes_mix(self):
        def boom():
            raise AssertionError("not needed: one scheme")

        assert versions.freshest(["20240105", "20240106", "x"], archived=boom) == (
            "20240106"
        )

    def test_nothing_parses_is_an_error(self):
        with pytest.raises(ValueError, match="No eligible versions of ds"):
            versions.freshest(["test", "junk"], key="ds")

    def test_none_is_an_error(self):
        with pytest.raises(LookupError):
            versions.freshest([], key="ds")


class TestSameScheme:
    """Without a declared scheme, only versions in the scheme of the most recently archived
    parseable version are eligible."""

    def test_facilities_dates_then_major_minor(self):
        fac = ["20210315", "20220901", "20230430", "23v2", "24v1", "25v3", "26v1"]
        e = versions.eligibility(fac, key="dcp_facilities", archived=_times(*fac))
        assert e.freshest == "26v1"
        assert e.latest == "26v1"
        assert sorted(e.skipped) == ["20210315", "20220901", "20230430"]
        assert "26v1, archived most recently, is major_minor" in e.skipped["20210315"]

    def test_hszones_school_year_then_date(self):
        archived = _times("2019-2020", "20240313")
        assert versions.freshest(archived, archived=archived) == "20240313"

    def test_reference_is_the_newest_parseable_not_the_newest(self):
        archived = _times("20240101", "24v1", "test")
        e = versions.eligibility(archived, archived=archived)
        assert e.freshest == "24v1"
        assert set(e.skipped) == {"20240101", "test"}

    def test_reference_follows_what_was_archived_last(self):
        archived = _times("23v2", "24v1", "20250101")
        assert versions.freshest(archived, archived=archived) == "20250101"

    def test_without_times_the_later_years_scheme_wins(self):
        assert versions.freshest(["20210315", "23v2", "26v1"]) == "26v1"

    def test_without_times_the_same_year_is_an_error(self):
        with pytest.raises(ValueError, match="several schemes"):
            versions.freshest(["24v1", "20240105"])

    def test_library_era_versions_without_times_dont_decide(self):
        archived = {**_times("24v1"), "20250101": None}
        assert versions.freshest(archived, archived=archived) == "24v1"


class TestDeclaredScheme:
    def test_only_the_declared_schemes_versions(self):
        listed = ["2019-20", "2024-25", "2025-26", "20240101", "test"]
        e = versions.eligibility(listed, scheme="school_year", archived=_times(*listed))
        assert e.declared
        assert e.freshest == "2025-26"
        assert e.latest == "2025-26"  # the most recently archived *eligible* version
        assert set(e.skipped) == {"20240101", "test"}
        assert "not a school_year version (declared)" in e.skipped["20240101"]

    def test_declared_parses_what_another_scheme_would_take_first(self):
        # 2011-12 is a month to Date, which is tried first; declared, it's a school year.
        assert (
            versions.freshest(["2010-11", "2011-12"], scheme="school_year") == "2011-12"
        )
        assert isinstance(versions.parse("2011-12"), versions.Date)

    def test_nothing_in_the_declared_scheme_is_an_error(self):
        with pytest.raises(ValueError, match="is a school_year version, its declared"):
            versions.freshest(["20240101"], key="ds", scheme="school_year")

    def test_unregistered_scheme_is_an_error(self):
        with pytest.raises(ValueError, match="isn't a registered version scheme"):
            versions.freshest(["20240101"], scheme="lunar")

    @pytest.mark.parametrize(
        "name, scheme",
        [
            ("date", versions.Date),
            ("major_minor", versions.MajorMinor),
            ("school_year", versions.SchoolYear),
            ("dcpy.lifecycle.versions:Date", versions.Date),
        ],
    )
    def test_scheme_names(self, name, scheme):
        assert versions.registered_scheme(name) is scheme


class TestLatest:
    def test_most_recently_archived_parseable(self):
        archived = _times("20240101", "20230101", "test")
        assert versions.latest(archived) == "20230101"

    def test_same_scheme(self):
        archived = _times("23v2", "20240101", "24v1")
        assert versions.latest(archived) == "24v1"

    def test_no_times_is_an_error(self):
        with pytest.raises(LookupError, match="archived last"):
            versions.latest({"20240101": None})


class TestSchoolYear:
    @pytest.mark.parametrize(
        "version, start, long",
        [("2025-26", 2025, False), ("2019-2020", 2019, True), ("1999-00", 1999, False)],
    )
    def test_parse(self, version, start, long):
        parsed = versions.parse(version)
        assert parsed == versions.SchoolYear(start_year=start, long=long)
        assert (parsed.calendar_year, parsed.label) == (start, version)

    @pytest.mark.parametrize("version", ["2025-27", "2019-2021", "2025-2026-27"])
    def test_not_school_years(self, version):
        assert versions.SchoolYear.try_parse(version) is None

    def test_order_by_start_year(self):
        listed = ["2019-20", "2025-26", "2023-2024", "2024-25"]
        assert versions.freshest(listed) == "2025-26"
        assert [v.label for v in sorted(versions.parse(v) for v in listed)] == [
            "2019-20",
            "2023-2024",
            "2024-25",
            "2025-26",
        ]

    def test_nonpublic_enrollment(self):
        # nysed_nonpublicenrollment's versions on DigitalOcean
        listed = [f"{y}-{(y + 1) % 100:02d}" for y in range(2019, 2026)]
        assert versions.freshest(listed, scheme="school_year") == "2025-26"
        assert versions.freshest(listed) == "2025-26"

    def test_against_other_schemes_by_calendar_year(self):
        assert versions.parse("2025-26") > versions.parse("20240101")
        with pytest.raises(ValueError, match="same year"):
            versions.parse("2025-26") < versions.parse("20250101")

    def test_bump(self):
        assert versions.bump("2024-25").label == "2025-26"
        assert versions.bump("2024-2025").label == "2025-2026"

    def test_invalid_month_isnt_a_date(self):
        assert versions.Date.try_parse("2019-20") is None
        assert versions.Date.try_parse("2024-13-01") is None


def test_release_of_and_next_patch():
    published = ["26v2", "26v2.1.10", "26v2.1", "26v2.1.9", "26v2.2", "junk"]
    assert versions.release_of("26v2.1", published) == [
        "26v2.1",
        "26v2.1.9",
        "26v2.1.10",
    ]
    assert versions.release_of("26v2.1.9", published)[0] == "26v2.1"
    assert versions.next_patch("26v2.1", published) == "26v2.1.11"
    assert versions.next_patch("26v2", published) == "26v2.0.1"
    assert versions.next_patch("24Q3", ["24Q3", "24Q3.1"]) == "24Q3.2"
