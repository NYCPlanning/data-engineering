from datetime import date
from unittest import TestCase

import pytest

from dcpy.connectors.registry import ConnectorConfigError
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


def _config(tmp_path, name: str, text: str):
    path = tmp_path / name
    path.write_text(text)
    return path


def test_default_schemes_without_config(monkeypatch):
    monkeypatch.setenv("DCPY_CONFIG", "")
    assert [s.path for s in versions.schemes()] == list(versions.DEFAULT_SCHEMES)
    assert all(s.source is None for s in versions.schemes())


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


def test_schemes_from_config_in_order(tmp_path, monkeypatch):
    a = _config(
        tmp_path,
        "a.yml",
        "version_schemes: ['dcpy.lifecycle.versions:Date']\nconnectors: {}\n",
    )
    b = _config(
        tmp_path,
        "b.yml",
        f"version_schemes: ['{__name__}:Calver', 'dcpy.lifecycle.versions:Date']\n",
    )
    monkeypatch.setenv("DCPY_CONFIG", f"{a}:{b}")
    registered = versions.schemes()
    assert [(s.scheme, s.source) for s in registered] == [
        (versions.Date, a),
        (Calver, b),
    ]
    assert versions.parse("cal-2024") == Calver(2024)
    assert versions.bump("cal-2024").label == "cal-2025"
    assert versions.parse("2024-01-01").label == "2024-01-01"
    with pytest.raises(ValueError, match=r"any version scheme \(Date, Calver\)"):
        versions.parse("24v1")  # MajorMinor isn't listed


@pytest.mark.parametrize(
    "text, error",
    [
        ("version_schemes: 'dcpy.lifecycle.versions:Date'", "must be a list"),
        ("version_schemes: ['dcpy.lifecycle.versions:Nope']", "Can't load"),
        ("version_schemes: ['dcpy.lifecycle.versions:parse']", "isn't a Version"),
        ("version_schemes: ['dcpy.lifecycle.versions']", "import path"),
    ],
)
def test_bad_scheme_config(tmp_path, monkeypatch, text, error):
    monkeypatch.setenv("DCPY_CONFIG", str(_config(tmp_path, "bad.yml", text)))
    with pytest.raises(ConnectorConfigError, match=error):
        versions.schemes()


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


class TestFreshest:
    def test_highest_by_version_order_not_listing_or_string_order(self):
        assert versions.freshest(["23v9", "24v10", "24v9"]) == "24v10"
        assert versions.freshest(["20240105", "2023", "20231231"]) == "20240105"

    def test_returns_the_string_as_archived(self):
        # Date labels differ by format; the version is the folder name, not a relabel.
        assert versions.freshest(["2024-01-05", "20240104"]) == "2024-01-05"

    def test_old_unparseable_versions_are_skipped_with_a_warning(self, caplog):
        assert (
            versions.freshest(["20240105", "test", "23v1_1"], latest="20240105")
            == "20240105"
        )
        assert "skipping ['23v1_1', 'test']" in caplog.text

    def test_latest_is_only_computed_when_needed(self):
        def boom():
            raise AssertionError("not needed: everything parses")

        assert versions.freshest(["20240105", "20240106"], latest=boom) == "20240106"
        assert versions.freshest(["20240105", "test"], latest=lambda: "20240105")

    def test_newest_unparseable_is_an_error(self):
        with pytest.raises(ValueError, match="most recently archived version, 'test'"):
            versions.freshest(["20240105", "test"], key="ds", latest="test")

    def test_unparseable_without_latest_is_an_error(self):
        with pytest.raises(ValueError, match=r"of ds: \['test'\] don't parse"):
            versions.freshest(["20240105", "test"], key="ds")

    def test_nothing_parses_is_an_error(self):
        with pytest.raises(ValueError, match="none of"):
            versions.freshest(["test", "junk"], latest="test")

    def test_incomparable_is_an_error(self):
        with pytest.raises(ValueError, match="don't share an order"):
            versions.freshest(["24v1", "20240105"])

    def test_none_is_an_error(self):
        with pytest.raises(LookupError):
            versions.freshest([], key="ds")
