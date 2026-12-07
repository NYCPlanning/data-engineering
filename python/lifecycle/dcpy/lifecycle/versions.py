"""Version strings and the schemes that parse, order and bump them.

A scheme is a `Version` subclass. `parse()` tries the registered schemes in order: those listed
under `version_schemes:` in the DCPY_CONFIG files (import paths, `module.path:Class`), or, when no
file lists any, lifecycle's own `DEFAULT_SCHEMES`. Below lifecycle a version is an opaque string."""

from __future__ import annotations

import re
import threading
from abc import abstractmethod
from dataclasses import dataclass, field, fields, is_dataclass
from datetime import date
from enum import StrEnum
from functools import total_ordering
from pathlib import Path
from typing import Callable, Iterable

from dateutil.relativedelta import relativedelta
from pydantic import BaseModel

from dcpy.connectors.registry import (
    ConnectorConfigError,
    config_paths_from_env,
    import_object,
    read_config_section,
    register_config_section,
)
from dcpy.utils.logging import logger


class DateVersionFormat(StrEnum):
    fiscal_year = "Fiscal Year"
    quarter = "Quarter"
    month = "Month"
    date = "Date"
    # ingest's default version (the run date): 20240105
    compact_date = "Compact Date"
    compact_month = "Compact Month"  # 202401
    year = "Year"  # 2024


@dataclass
class RegexSpmMatch:
    string: str
    match: re.Match | None = None

    def __eq__(self, pattern: object):
        if not isinstance(pattern, str):
            return False
        self.match = re.match(re.compile(pattern), self.string)
        return self.match is not None

    def __getitem__(self, group: int | str) -> str:
        # Groups are only read inside a matched `case`, and every group in the
        # patterns below is mandatory — so a miss here is a bug, not a None.
        if self.match is None:
            raise LookupError(f"No pattern has been matched against {self.string!r}")
        value = self.match[group]
        if value is None:
            raise LookupError(f"Group {group!r} did not participate in the match")
        return value


class VersionSubType(StrEnum):
    major = "major"
    minor = "minor"
    patch = "patch"


@total_ordering
class Version:
    """A version scheme. Subclasses parse their own strings (`try_parse`) and bump themselves."""

    @classmethod
    def try_parse(cls, v: str) -> Version | None:
        """This scheme's version for `v`, or None if `v` isn't one."""
        raise NotImplementedError("Version is an abstract class")

    @property
    @abstractmethod
    def label(self) -> str:
        raise NotImplementedError("Version is an abstract class")

    @property
    def calendar_year(self) -> int | None:
        """The calendar year this version falls in, if it has one. Date versions order against
        other schemes by it."""
        return None

    def bump(self, bump_type: VersionSubType | None, bump_by: int) -> Version:
        raise ValueError(f"Unsupported version format {self}")

    def __lt__(self, other) -> bool:
        raise NotImplementedError("Version is an abstract class")

    def __eq__(self, other) -> bool:
        raise NotImplementedError("Version is an abstract class")


@dataclass
class MajorMinor(Version):
    year: int
    major: int
    minor: int = 0
    patch: int = 0

    @classmethod
    def try_parse(cls, v: str) -> MajorMinor | None:
        match RegexSpmMatch(v):
            case r"^(\d{2})v(\d+)$" as m:
                return MajorMinor(year=int(m[1]), major=int(m[2]))
            case r"^(\d{2})v(\d+)\.(\d+)$" as m:
                return MajorMinor(year=int(m[1]), major=int(m[2]), minor=int(m[3]))
            case r"^(\d{2})v(\d+)\.(\d+)\.(\d+)$" as m:
                return MajorMinor(
                    year=int(m[1]), major=int(m[2]), minor=int(m[3]), patch=int(m[4])
                )
            case _:
                return None

    @property
    def calendar_year(self) -> int:
        return self.year + 2000

    def bump(self, bump_type: VersionSubType | None, bump_by: int) -> MajorMinor:
        match bump_type:
            case VersionSubType.minor:
                return MajorMinor(
                    year=self.year, major=self.major, minor=self.minor + bump_by
                )
            case VersionSubType.major | None:
                return MajorMinor(year=self.year, major=self.major + bump_by)
            case VersionSubType.patch:
                return MajorMinor(
                    year=self.year,
                    major=self.major,
                    minor=self.minor,
                    patch=self.patch + bump_by,
                )
            case _:
                raise ValueError(f"Unsupported version format {self}")

    @property
    def label(self) -> str:
        if self.minor == 0 and self.patch == 0:
            return f"{self.year}v{self.major}"
        elif self.minor != 0 and self.patch == 0:
            return f"{self.year}v{self.major}.{self.minor}"
        else:
            return f"{self.year}v{self.major}.{self.minor}.{self.patch}"

    def __lt__(self, other) -> bool:
        match other:
            case MajorMinor():
                return (self.year, self.major, self.minor, self.patch) < (
                    other.year,
                    other.major,
                    other.minor,
                    other.patch,
                )
            case Date():
                self_year = self.year + 2000
                if self_year != other.date.year:
                    return self_year < other.date.year
                else:
                    raise ValueError(
                        "Cannot compare Date and MajorMinor versions of the same year"
                    )
            case _:
                raise TypeError(f"Cannot compare Version with type '{type(other)}'")

    def __eq__(self, other) -> bool:
        match other:
            case MajorMinor():
                return (self.year, self.major, self.minor, self.patch) == (
                    other.year,
                    other.major,
                    other.minor,
                    other.patch,
                )
            case _:
                return False


@dataclass
class Date(Version):
    date: date
    format: DateVersionFormat
    patch: int = 0

    @classmethod
    def try_parse(cls, v: str) -> Date | None:
        match RegexSpmMatch(v):
            case r"^FY(\d{4})$" as m:
                return Date(
                    date(int(m[1]), 1, 1),
                    format=DateVersionFormat.fiscal_year,
                )
            case r"^(\d{2})Q(\d)$" as m:
                return Date(
                    date(2000 + int(m[1]), int(m[2]) * 3 - 2, 1),
                    format=DateVersionFormat.quarter,
                )
            case r"^(\d{2})Q(\d)\.(\d+)$" as m:
                return Date(
                    date(2000 + int(m[1]), int(m[2]) * 3 - 2, 1),
                    format=DateVersionFormat.quarter,
                    patch=int(m[3]),
                )
            case r"^(\d{4})-(\d{2})-(\d{2})$" as m:
                return Date(
                    date(int(m[1]), int(m[2]), int(m[3])),
                    format=DateVersionFormat.date,
                )
            case r"^(\d{4})-(\d{2})-(\d{2})\.(\d+)$" as m:
                return Date(
                    date(int(m[1]), int(m[2]), int(m[3])),
                    format=DateVersionFormat.date,
                    patch=int(m[4]),
                )
            case r"^(\d{4})(\d{2})(\d{2})$" as m:
                return Date._checked(
                    int(m[1]), int(m[2]), int(m[3]), DateVersionFormat.compact_date
                )
            case r"^(\d{4})(\d{2})(\d{2})\.(\d+)$" as m:
                return Date._checked(
                    int(m[1]),
                    int(m[2]),
                    int(m[3]),
                    DateVersionFormat.compact_date,
                    patch=int(m[4]),
                )
            case r"^(\d{4})(\d{2})$" as m:
                return Date._checked(
                    int(m[1]), int(m[2]), 1, DateVersionFormat.compact_month
                )
            case r"^(\d{4})$" as m:
                return Date(date(int(m[1]), 1, 1), format=DateVersionFormat.year)
            case r"^(\d{4})-(\d{2})$" as m:
                return Date(
                    date(int(m[1]), int(m[2]), 1),
                    format=DateVersionFormat.month,
                )
            case r"^(\d{4})-(\d{2}).(\d+)$" as m:
                return Date(
                    date(int(m[1]), int(m[2]), 1),
                    format=DateVersionFormat.month,
                    patch=int(m[3]),
                )
            case _:
                return None

    @classmethod
    def _checked(
        cls, year: int, month: int, day: int, format: DateVersionFormat, patch: int = 0
    ) -> Date | None:
        """A compact date that isn't a real date (e.g. 20241399) isn't a Date version."""
        try:
            return Date(date(year, month, day), format=format, patch=patch)
        except ValueError:
            return None

    @property
    def calendar_year(self) -> int:
        return self.date.year

    def bump(self, bump_type: VersionSubType | None, bump_by: int) -> Date:
        match self.format, bump_type:
            case DateVersionFormat.fiscal_year | DateVersionFormat.year, None:
                return Date(
                    date=self.date + relativedelta(years=bump_by), format=self.format
                )
            case DateVersionFormat.quarter, None:
                return Date(
                    date=self.date + relativedelta(months=bump_by * 3),
                    format=self.format,
                )
            case DateVersionFormat.month | DateVersionFormat.compact_month, None:
                return Date(
                    date=self.date + relativedelta(months=bump_by), format=self.format
                )
            case (
                DateVersionFormat.quarter
                | DateVersionFormat.month
                | DateVersionFormat.date
                | DateVersionFormat.compact_date,
                VersionSubType.patch,
            ):
                return Date(
                    date=self.date, format=self.format, patch=self.patch + bump_by
                )
            case DateVersionFormat.date, None:
                raise NotImplementedError(
                    "Date version cannot be bumped except for patch"
                )
            case _, None:
                raise ValueError(f"Unsupported date format {self.format}")
            case _:
                raise ValueError(
                    f"Version subtype {bump_type} not applicable for Date versions"
                )

    @property
    def label(self) -> str:
        match self.format:
            case DateVersionFormat.fiscal_year:
                if self.patch == 0:
                    return f"FY{self.date.strftime('%Y')}"
                else:
                    return f"FY{self.date.strftime('%Y')}.{self.patch}"
            case DateVersionFormat.quarter:
                if self.patch == 0:
                    return (
                        f"{self.date.strftime('%y')}Q{int((self.date.month + 2) / 3)}"
                    )
                else:
                    return f"{self.date.strftime('%y')}Q{int((self.date.month + 2) / 3)}.{self.patch}"
            case DateVersionFormat.month:
                if self.patch == 0:
                    return self.date.strftime("%Y-%m")
                else:
                    return f"{self.date.strftime('%Y-%m')}.{self.patch}"
            case DateVersionFormat.date:
                if self.patch == 0:
                    return self.date.strftime("%Y-%m-%d")
                else:
                    return f"{self.date.strftime('%Y-%m-%d')}.{self.patch}"
            case DateVersionFormat.compact_date:
                if self.patch == 0:
                    return self.date.strftime("%Y%m%d")
                else:
                    return f"{self.date.strftime('%Y%m%d')}.{self.patch}"
            case DateVersionFormat.compact_month:
                return self.date.strftime("%Y%m")
            case DateVersionFormat.year:
                return self.date.strftime("%Y")
            case _:
                raise ValueError(f"Unsupported DateVersionFormat '{self.format}'")

    def __lt__(self, other) -> bool:
        match other:
            case Date():
                return (self.date, self.format, self.patch) < (
                    other.date,
                    other.format,
                    other.patch,
                )
            case Version() if (other_year := other.calendar_year) is not None:
                if self.date.year != other_year:
                    return self.date.year < other_year
                else:
                    raise ValueError(
                        f"Cannot compare Date and {type(other).__name__} versions of the same year"
                    )
            case _:
                raise TypeError(f"Cannot compare Version with type '{type(other)}'")

    def __eq__(self, other) -> bool:
        match other:
            case Date():
                return (self.date, self.format, self.patch) == (
                    other.date,
                    other.format,
                    other.patch,
                )
            case _:
                return False


def generate_today() -> Date:
    return Date(date=date.today(), format=DateVersionFormat.date)


def generate_first_of_month() -> Date:
    return Date(date=date.today().replace(day=1), format=DateVersionFormat.date)


class BumpLatestRelease(BaseModel):
    bump_latest_release: int


class PinToSourceDataset(BaseModel):
    pin_to_source_dataset: str


class SimpleVersionStrategy(StrEnum):
    today = "today"
    first_of_month = "first_of_month"
    bump_latest_release = "bump_latest_release"


VersionStrategy = SimpleVersionStrategy | BumpLatestRelease | PinToSourceDataset


VERSION_SCHEMES_SECTION = "version_schemes"
register_config_section(VERSION_SCHEMES_SECTION)

DEFAULT_SCHEMES = (
    "dcpy.lifecycle.versions:MajorMinor",
    "dcpy.lifecycle.versions:Date",
)


@dataclass(frozen=True)
class RegisteredScheme:
    path: str  # module.path:Class
    scheme: type[Version]
    source: Path | None  # the DCPY_CONFIG file that listed it; None for DEFAULT_SCHEMES


def load_schemes(paths: list[Path]) -> list[RegisteredScheme]:
    """The `version_schemes:` of each file, in order (repeats dropped). When no file has the
    section, DEFAULT_SCHEMES."""
    listed: list[tuple[str, Path | None]] = []
    for path, entries in read_config_section(paths, VERSION_SCHEMES_SECTION):
        if not isinstance(entries, list) or not all(
            isinstance(e, str) for e in entries
        ):
            raise ConnectorConfigError(
                f"{path}: {VERSION_SCHEMES_SECTION} must be a list of 'module.path:Class'"
            )
        listed += [(e, path) for e in entries]
    if not listed:
        listed = [(e, None) for e in DEFAULT_SCHEMES]

    schemes: dict[str, RegisteredScheme] = {}
    for import_path, source in listed:
        if import_path in schemes:
            continue
        scheme = import_object(import_path)
        if not (isinstance(scheme, type) and issubclass(scheme, Version)):
            raise ConnectorConfigError(
                f"{source}: version scheme {import_path!r} isn't a Version subclass"
            )
        schemes[import_path] = RegisteredScheme(import_path, scheme, source)
    return list(schemes.values())


_schemes: dict[tuple[Path, ...], list[RegisteredScheme]] = {}
_schemes_lock = threading.Lock()


def schemes() -> list[RegisteredScheme]:
    """The schemes `parse()` tries, in order, from the files in DCPY_CONFIG (read once per
    value of DCPY_CONFIG)."""
    paths = tuple(config_paths_from_env())
    with _schemes_lock:
        if paths not in _schemes:
            _schemes[paths] = load_schemes(list(paths))
        return _schemes[paths]


def parse(v: str) -> Version:
    """Takes a version string and parses it with the first registered scheme that matches"""
    registered = schemes()
    for s in registered:
        if (parsed := s.scheme.try_parse(v)) is not None:
            return parsed
    raise ValueError(
        f"Tried to parse version {v} but it did not match the expected format "
        f"of any version scheme ({', '.join(s.scheme.__name__ for s in registered)})"
    )


# What a version can be asked for by, instead of a version string. There are no pointer folders:
# both are computed from what's archived.
# `freshest`: the highest version by version order (the schemes above). What builds resolve.
FRESHEST = "freshest"
# `latest`: the most recently archived version, from archive times. For QA and debugging only;
# builds refuse it, since re-archiving an older version makes it latest.
LATEST = "latest"


def freshest(
    versions: Iterable[str],
    *,
    key: str = "",
    latest: str | Callable[[], str | None] | None = None,
) -> str:
    """The highest of `versions` by version order: the input string, not a relabel.

    Versions no registered scheme parses are skipped, with a warning naming them, unless one of
    them is `latest` (the most recently archived version; pass it, or a function computing it,
    which is called only when something doesn't parse): then where the newest data sorts is
    unknown, and it's an error. Without `latest`, any unparseable version is an error.
    Also ValueError when nothing parses, or two versions can't be compared (e.g. a Date and a
    MajorMinor in the same year), and LookupError when there are none."""
    what = f" of {key}" if key else ""
    strings = list(versions)
    if not strings:
        raise LookupError(f"No versions{what} to pick the freshest from")
    parsed: dict[str, Version] = {}
    unparseable = []
    for v in strings:
        try:
            parsed[v] = parse(v)
        except ValueError:
            unparseable.append(v)
    names = ", ".join(s.scheme.__name__ for s in schemes())
    fix = (
        "Pin a version, or register a scheme for it (version_schemes: in DCPY_CONFIG)."
    )
    if not parsed:
        raise ValueError(
            f"Can't pick the freshest version{what}: none of {sorted(unparseable)} parse "
            f"under any version scheme ({names}). {fix}"
        )
    if unparseable:
        newest = latest() if callable(latest) else latest
        if newest is None:
            raise ValueError(
                f"Can't pick the freshest version{what}: {sorted(unparseable)} don't parse "
                f"under any version scheme ({names}), and which version was archived last "
                f"isn't known here. {fix}"
            )
        if newest in unparseable:
            raise ValueError(
                f"Can't pick the freshest version{what}: the most recently archived version, "
                f"{newest!r}, doesn't parse under any version scheme ({names}), so where the "
                f"newest data sorts is unknown. {fix}"
            )
        logger.warning(
            f"Freshest version{what}: skipping {sorted(unparseable)}, which don't parse under "
            f"any version scheme ({names})"
        )
    try:
        return max(parsed, key=lambda v: parsed[v])
    except (TypeError, ValueError) as e:
        raise ValueError(
            f"Can't pick the freshest version{what}: its versions don't share an order "
            f"({e}). Pin a version."
        ) from e


def sort(versions: list[Version]) -> list[Version]:
    """
    Sorts version in ascending order: from oldest to newest.
    """
    version_types = set([type(v) for v in versions])
    # can't compare different types
    if len(version_types) > 1:
        # only handle date-like versions
        raise TypeError(
            f"Can't sort mixed types of dataset versions: {[v.__name__ for v in version_types]}"
        )
    return sorted(versions)


def is_newer(version_1: str, version_2: str) -> bool:
    """
    Compares `version_1` to `version_2`. Returns True if `version_1` is newer than `version_2`.
    Both versions are expected to be of same Version subtype.
    """
    version_1_obj = parse(version_1)
    version_2_obj = parse(version_2)
    return version_1_obj > version_2_obj


def group_versions_by_base(version: str, versions_list: list[str]) -> list[str]:
    """
    Groups versions by their base, ignoring patch differences, and returns a list of matching versions
    in ascending order (from oldest to newest).

    Example:

    ```python
    version = '24Q1'
    versions_list = ['24Q1', '24Q1.1', '24v3', '24v3.0.1', '23Q1']

    matching_versions = group_versions_by_base(version, versions_list)
    print(matching_versions)  # Output: ['24Q1', '24Q1.1']
    ```
    """
    parsed_version = parse(version)
    same_version_type_lst = [
        v for v in versions_list if isinstance(parse(v), type(parsed_version))
    ]

    def is_matching_version(base_version: Version, compare_version: Version) -> bool:
        """Helper function to check if compare_version matches base_version except for the patch."""
        assert is_dataclass(base_version) and is_dataclass(
            compare_version
        )  # This line is to appease mypy

        # Get Version key-value pairs excluding "patch" attribute to use for comparison
        base_fields = {
            field.name: getattr(base_version, field.name)
            for field in fields(base_version)
            if field.name != "patch"
        }
        compare_fields = {
            field.name: getattr(compare_version, field.name)
            for field in fields(compare_version)
            if field.name != "patch"
        }
        return base_fields == compare_fields

    # Filter versions for matching attributes (excluding patch)
    matching_versions = [
        v
        for v in same_version_type_lst
        if is_matching_version(parsed_version, parse(v))
    ]

    return sorted(matching_versions)


def bump(
    previous_version: str | Version,
    bump_type: VersionSubType | None = None,
    bump_by: int | None = None,
) -> Version:
    """Takes a version string or Version (a string is parsed with the registered schemes), and
    returns the bumped Version"""
    if isinstance(previous_version, str):
        previous_version = parse(previous_version)
    if not isinstance(previous_version, Version):
        raise ValueError(f"Unsupported version format {previous_version}")
    return previous_version.bump(bump_type, bump_by or 1)


@dataclass(order=True)
class DraftVersionRevision:
    revision_num: int
    revision_summary: str = field(compare=False)

    def __post_init__(self):
        max_string_length = 50  # random max length. may need to revise

        if not isinstance(self.revision_num, int) or self.revision_num <= 0:
            raise ValueError(
                f"revision_num must be a positive integer, got {self.revision_num}"
            )
        if len(self.revision_summary) > max_string_length:
            raise ValueError(
                f"revision_summary must be no more than {max_string_length} characters, got {len(self.revision_summary)} characters"
            )

    @property
    def label(self) -> str:
        if self.revision_summary == "":
            return f"{self.revision_num}"
        else:
            return f"{self.revision_num}-{self.revision_summary}"


def parse_draft_version(v: str) -> DraftVersionRevision:
    """Takes a version string and attempts to parse it into DraftVersionRevision object."""
    revision_num_str, *rest = v.split("-", 1)
    revision_summary = rest[0] if len(rest) == 1 else ""
    try:
        revision_num = int(revision_num_str)
    except ValueError:
        raise ValueError(f"Unsupported draft version revision format {v}")

    return DraftVersionRevision(revision_num, revision_summary)


@dataclass(order=True)
class PlanVersionRevision:
    """Plan version revision with integer number and optional note.

    Similar to DraftVersionRevision but uses underscores instead of hyphens.
    Format: {revision_num}_{plan_note} or just {revision_num}
    """

    revision_num: int
    plan_note: str = field(compare=False, default="")

    def __post_init__(self):
        max_string_length = 50

        if not isinstance(self.revision_num, int) or self.revision_num <= 0:
            raise ValueError(
                f"revision_num must be a positive integer, got {self.revision_num}"
            )
        if len(self.plan_note) > max_string_length:
            raise ValueError(
                f"plan_note must be no more than {max_string_length} characters, got {len(self.plan_note)} characters"
            )
        # Validate plan_note only contains letters, numbers, and underscores
        if self.plan_note and not all(c.isalnum() or c == "_" for c in self.plan_note):
            raise ValueError(
                f"plan_note must only contain alphanumeric characters and underscores, got '{self.plan_note}'"
            )

    @property
    def label(self) -> str:
        if self.plan_note == "":
            return f"{self.revision_num}"
        else:
            return f"{self.revision_num}_{self.plan_note}"


def parse_plan_version(v: str) -> PlanVersionRevision:
    """Takes a version string and attempts to parse it into PlanVersionRevision object."""
    revision_num_str, *rest = v.split("_", 1)
    plan_note = rest[0] if len(rest) == 1 else ""
    try:
        revision_num = int(revision_num_str)
    except ValueError:
        raise ValueError(f"Unsupported plan version revision format {v}")

    return PlanVersionRevision(revision_num, plan_note)
