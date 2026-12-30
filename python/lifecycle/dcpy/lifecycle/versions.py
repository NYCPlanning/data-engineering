"""Version strings and the schemes that parse, order and bump them.

A scheme is a `Version` subclass. `parse()` tries the registered schemes in order: those a setup
function registered (`register_scheme`; DCP's are in dcpy.gde.setup()), or, when none did,
lifecycle's own `DEFAULT_SCHEMES`. Below lifecycle a version is an opaque string."""

from __future__ import annotations

import re
import threading
from abc import abstractmethod
from dataclasses import dataclass, field, fields, is_dataclass, replace
from datetime import date, datetime, timezone
from enum import StrEnum
from functools import total_ordering
from typing import TYPE_CHECKING, Callable, ClassVar, Iterable, Iterator, Mapping

from dateutil.relativedelta import relativedelta
from pydantic import BaseModel

from dcpy.lifecycle import setup
from dcpy.utils.logging import logger

if TYPE_CHECKING:
    from dcpy.product_metadata.models.metadata.org import Cadence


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


@dataclass(frozen=True, order=True)
class Cycle:
    """A span of the shared cycle grid a version falls in: a month (`2026-05`) or a quarter
    (`2026 Q2`). Versions in different schemes meet on it."""

    year: int
    month: int  # the cycle's first month
    months: int = 1  # 1 for a month, 3 for a quarter

    @classmethod
    def of_month(cls, year: int, month: int) -> Cycle:
        return cls(year, month)

    @classmethod
    def of_quarter(cls, year: int, quarter: int) -> Cycle:
        if not 1 <= quarter <= 4:
            raise ValueError(f"No quarter {quarter}")
        return cls(year, quarter * 3 - 2, 3)

    @property
    def quarter(self) -> int:
        return (self.month - 1) // 3 + 1

    @property
    def start(self) -> date:
        return date(self.year, self.month, 1)

    @property
    def end(self) -> date:
        """The first day after the cycle."""
        return self.start + relativedelta(months=self.months)

    @property
    def label(self) -> str:
        if self.months == 3:
            return f"{self.year} Q{self.quarter}"
        return f"{self.year}-{self.month:02d}"

    def __str__(self) -> str:
        return self.label


class VersionSubType(StrEnum):
    major = "major"
    minor = "minor"
    patch = "patch"


@total_ordering
class Version:
    """A version scheme. Subclasses parse their own strings (`try_parse`) and bump themselves.

    `name` is what an ingest template's `version_scheme:` calls it (defaults to the class name
    in snake case)."""

    name: ClassVar[str] = ""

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

    def cycle(self) -> Cycle | None:
        """The month or quarter this version is for, when the scheme alone tells (a date, a
        quarter, a Geosupport release). A major_minor version's needs the product's cadence:
        see dcpy.lifecycle.product_versions."""
        return None

    def bump(self, bump_type: VersionSubType | None, bump_by: int) -> Version:
        raise ValueError(f"Unsupported version format {self}")

    @property
    def base(self) -> Version:
        """The release this version patches (26v2.1.1 -> 26v2.1, 24Q3.1 -> 24Q3), or itself
        when it isn't a patch."""
        if getattr(self, "patch", 0) and is_dataclass(self):
            return replace(self, patch=0)  # type: ignore[call-arg]
        return self

    @property
    def is_patch(self) -> bool:
        return self.base is not self

    def next(self, cadence: Cadence | None = None) -> Version:
        """The version after this one: the next release, never a patch. Greater than this one,
        and in the same scheme. Schemes whose release rhythm isn't in the string (major_minor,
        day dates) take it from the product's `cadence`, and raise ValueError without one."""
        raise ValueError(f"{type(self).__name__} versions have no successor rule")

    def __lt__(self, other) -> bool:
        raise NotImplementedError("Version is an abstract class")

    def __eq__(self, other) -> bool:
        raise NotImplementedError("Version is an abstract class")


@dataclass
class MajorMinor(Version):
    name: ClassVar[str] = "major_minor"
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

    def next(self, cadence: Cadence | None = None) -> MajorMinor:
        """The next version on the cadence's grid: with 4 a year and 2 minors each, 26v2 ->
        26v2.1 -> 26v2.2 -> 26v3, and 26v4.2 -> 27v1. A version off the grid (a patch, 26v2.3,
        26v5) goes to the first grid version after it."""
        if cadence is None:
            raise ValueError(
                f"{self.label}: a major_minor version's successor needs a cadence"
            )
        if self.major < 1:
            nxt = MajorMinor(year=self.year, major=1)
        elif self.major <= cadence.per_year and self.minor < cadence.minors:
            nxt = MajorMinor(year=self.year, major=self.major, minor=self.minor + 1)
        elif self.major < cadence.per_year:
            nxt = MajorMinor(year=self.year, major=self.major + 1)
        else:
            nxt = MajorMinor(year=self.year + 1, major=1)
        if nxt.year > 99:
            raise ValueError(f"{self.label}: no two-digit year after it")
        return nxt

    @property
    def label(self) -> str:
        if self.minor == 0 and self.patch == 0:
            return f"{self.year:02d}v{self.major}"
        elif self.minor != 0 and self.patch == 0:
            return f"{self.year:02d}v{self.major}.{self.minor}"
        else:
            return f"{self.year:02d}v{self.major}.{self.minor}.{self.patch}"

    def __lt__(self, other) -> bool:
        match other:
            case MajorMinor():
                return (self.year, self.major, self.minor, self.patch) < (
                    other.year,
                    other.major,
                    other.minor,
                    other.patch,
                )
            # By calendar year, as the other schemes compare, so a < b and b > a agree.
            case Version() if (other_year := other.calendar_year) is not None:
                if self.calendar_year != other_year:
                    return self.calendar_year < other_year
                raise ValueError(
                    f"Cannot compare MajorMinor and {type(other).__name__} versions of the "
                    "same year"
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
    name: ClassVar[str] = "date"
    date: date
    format: DateVersionFormat
    patch: int = 0

    @classmethod
    def try_parse(cls, v: str) -> Date | None:
        match RegexSpmMatch(v):
            case r"^FY(\d{4})$" as m:
                return Date._checked(int(m[1]), 1, 1, DateVersionFormat.fiscal_year)
            case r"^(\d{2})Q(\d)$" as m:
                return Date._checked(
                    2000 + int(m[1]), int(m[2]) * 3 - 2, 1, DateVersionFormat.quarter
                )
            case r"^(\d{2})Q(\d)\.(\d+)$" as m:
                return Date._checked(
                    2000 + int(m[1]),
                    int(m[2]) * 3 - 2,
                    1,
                    DateVersionFormat.quarter,
                    patch=int(m[3]),
                )
            case r"^(\d{4})-(\d{2})-(\d{2})$" as m:
                return Date._checked(
                    int(m[1]), int(m[2]), int(m[3]), DateVersionFormat.date
                )
            case r"^(\d{4})-(\d{2})-(\d{2})\.(\d+)$" as m:
                return Date._checked(
                    int(m[1]),
                    int(m[2]),
                    int(m[3]),
                    DateVersionFormat.date,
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
                return Date._checked(int(m[1]), 1, 1, DateVersionFormat.year)
            # A month that isn't one (2019-20) isn't a Date: it may be a SchoolYear.
            case r"^(\d{4})-(\d{2})$" as m:
                return Date._checked(int(m[1]), int(m[2]), 1, DateVersionFormat.month)
            case r"^(\d{4})-(\d{2})\.(\d+)$" as m:
                return Date._checked(
                    int(m[1]), int(m[2]), 1, DateVersionFormat.month, patch=int(m[3])
                )
            case _:
                return None

    @classmethod
    def _checked(
        cls, year: int, month: int, day: int, format: DateVersionFormat, patch: int = 0
    ) -> Date | None:
        """A date that isn't a real one (e.g. 20241399, 2019-20, 24Q5, 0000) isn't a Date
        version."""
        try:
            return Date(date(year, month, day), format=format, patch=patch)
        except ValueError:
            return None

    @property
    def calendar_year(self) -> int:
        return self.date.year

    def cycle(self) -> Cycle | None:
        match self.format:
            case DateVersionFormat.quarter:
                return Cycle.of_quarter(self.date.year, (self.date.month + 2) // 3)
            case DateVersionFormat.year | DateVersionFormat.fiscal_year:
                return None
            case _:
                return Cycle.of_month(self.date.year, self.date.month)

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

    # how many months a release spans when the format alone says
    _FORMAT_MONTHS: ClassVar[dict[DateVersionFormat, int]] = {
        DateVersionFormat.fiscal_year: 12,
        DateVersionFormat.year: 12,
        DateVersionFormat.quarter: 3,
        DateVersionFormat.month: 1,
        DateVersionFormat.compact_month: 1,
    }

    def next(self, cadence: Cadence | None = None) -> Date:
        """The first day of the next release's span, in the same format. A year, a quarter or
        a month spans what it says; a day date (2026-05-01, 20260501) spans the cadence's
        months (monthly: 2026-05-01 -> 2026-06-01; quarterly: 2026-05-14 -> 2026-07-01).
        A cadence that doesn't fit the format (a monthly quarter) is a ValueError."""
        span = self._FORMAT_MONTHS.get(self.format)
        months = cadence.months_per_release if cadence else span
        if months is None:
            raise ValueError(
                f"{self.label}: a day date's successor needs a cadence (monthly, quarterly)"
            )
        if span is not None and months != span and not (span == 3 and months % 3 == 0):
            raise ValueError(
                f"{self.label}: a {self.format} version can't be released every "
                f"{months} month(s)"
            )
        # the start of the span this date falls in, then the next one
        index = (self.date.year * 12 + self.date.month - 1) // months * months + months
        return Date(date(index // 12, index % 12 + 1, 1), format=self.format)

    @property
    def label(self) -> str:
        # Not strftime: %Y doesn't zero-pad years before 1000 on every platform.
        d = self.date
        year, month, day = f"{d.year:04d}", f"{d.month:02d}", f"{d.day:02d}"
        patch = f".{self.patch}" if self.patch else ""
        match self.format:
            case DateVersionFormat.fiscal_year:
                return f"FY{year}{patch}"
            case DateVersionFormat.quarter:
                return f"{d.year % 100:02d}Q{(d.month + 2) // 3}{patch}"
            case DateVersionFormat.month:
                return f"{year}-{month}{patch}"
            case DateVersionFormat.date:
                return f"{year}-{month}-{day}{patch}"
            case DateVersionFormat.compact_date:
                return f"{year}{month}{day}{patch}"
            case DateVersionFormat.compact_month:
                return f"{year}{month}"
            case DateVersionFormat.year:
                return year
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


@dataclass
class SchoolYear(Version):
    """A school (academic) year: `2025-26` or `2025-2026`, ordered by the year it starts in.

    `2011-12` also reads as a month; Date is tried first, so a dataset whose early versions look
    like that declares `version_scheme: school_year` in its template."""

    name: ClassVar[str] = "school_year"
    start_year: int
    long: bool = False  # 2025-2026, not 2025-26

    @classmethod
    def try_parse(cls, v: str) -> SchoolYear | None:
        match RegexSpmMatch(v):
            case r"^(\d{4})-(\d{2})$" as m if int(m[2]) == (int(m[1]) + 1) % 100:
                return SchoolYear(start_year=int(m[1]))
            case r"^(\d{4})-(\d{4})$" as m if int(m[2]) == int(m[1]) + 1:
                return SchoolYear(start_year=int(m[1]), long=True)
            case _:
                return None

    @property
    def calendar_year(self) -> int:
        return self.start_year

    @property
    def label(self) -> str:
        end = self.start_year + 1
        return f"{self.start_year}-{end if self.long else f'{end % 100:02d}'}"

    def bump(self, bump_type: VersionSubType | None, bump_by: int) -> SchoolYear:
        if bump_type not in (None, VersionSubType.major):
            raise ValueError(f"School year {self.label} can't take a {bump_type} bump")
        return SchoolYear(start_year=self.start_year + bump_by, long=self.long)

    def next(self, cadence: Cadence | None = None) -> SchoolYear:
        return SchoolYear(start_year=self.start_year + 1, long=self.long)

    def __lt__(self, other) -> bool:
        match other:
            case SchoolYear():
                return self.start_year < other.start_year
            case Version() if (other_year := other.calendar_year) is not None:
                if self.start_year != other_year:
                    return self.start_year < other_year
                raise ValueError(
                    f"Cannot compare SchoolYear and {type(other).__name__} versions of the "
                    "same year"
                )
            case _:
                raise TypeError(f"Cannot compare Version with type '{type(other)}'")

    def __eq__(self, other) -> bool:
        match other:
            case SchoolYear():
                return self.start_year == other.start_year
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


DEFAULT_SCHEMES: tuple[type[Version], ...] = (MajorMinor, Date, SchoolYear)


@dataclass(frozen=True)
class RegisteredScheme:
    scheme: type[Version]
    origin: str | None  # who registered it; None for DEFAULT_SCHEMES

    @property
    def path(self) -> str:
        """module.path:Class"""
        return f"{self.scheme.__module__}:{self.scheme.__qualname__}"


_registered: dict[type[Version], RegisteredScheme] = {}
_schemes_lock = threading.Lock()


def register_scheme(scheme: type[Version], *, origin: str | None = None) -> None:
    """Add `scheme` after those registered already. Registering one again does nothing."""
    setup.ensure()
    if not (isinstance(scheme, type) and issubclass(scheme, Version)):
        raise TypeError(f"version scheme {scheme!r} isn't a Version subclass")
    with _schemes_lock:
        _registered.setdefault(scheme, RegisteredScheme(scheme, origin))


def clear_schemes() -> None:
    """Forget every registered scheme (DEFAULT_SCHEMES apply again)."""
    setup.ensure()
    with _schemes_lock:
        _registered.clear()


def schemes() -> list[RegisteredScheme]:
    """The schemes `parse()` tries, in order: the registered ones, or DEFAULT_SCHEMES when none
    are. The first call runs DCPY_SETUP when no setup has run."""
    setup.ensure()
    with _schemes_lock:
        if _registered:
            return list(_registered.values())
    return [RegisteredScheme(s, None) for s in DEFAULT_SCHEMES]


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
# Both choose only among a dataset's eligible versions (see `eligibility`).
# `freshest`: the highest version by version order (the schemes above). What builds resolve.
FRESHEST = "freshest"
# `latest`: the most recently archived version, from archive times. For QA and debugging only;
# builds refuse it, since re-archiving an older version makes it latest.
LATEST = "latest"


def scheme_name(scheme: type[Version]) -> str:
    """What a template's `version_scheme:` calls `scheme`."""
    return scheme.name or re.sub(r"(?<!^)(?=[A-Z])", "_", scheme.__name__).lower()


def registered_scheme(name: str) -> type[Version]:
    """The registered scheme called `name` (see scheme_name). ValueError if none is."""
    registered = schemes()
    for s in registered:
        if name in (scheme_name(s.scheme), s.path):
            return s.scheme
    raise ValueError(
        f"version_scheme {name!r} isn't a registered version scheme "
        f"({', '.join(scheme_name(s.scheme) for s in registered)})"
    )


ArchiveTimes = Mapping[str, datetime | None]


def _utc(t: datetime) -> datetime:
    return t if t.tzinfo else t.replace(tzinfo=timezone.utc)


@dataclass
class Eligibility:
    """Which of a dataset's versions `latest` and `freshest` choose from, and why the others
    are skipped. See `eligibility`."""

    key: str
    scheme: type[Version]  # the one scheme every eligible version is in
    declared: bool  # the template named `scheme`, rather than it being inferred
    eligible: dict[str, Version]
    skipped: dict[str, str]  # version: why it's ineligible
    archived: ArchiveTimes | None  # archive times, when they were known or needed

    @property
    def freshest(self) -> str:
        """The highest eligible version, by version order: the string as archived."""
        try:
            return max(self.eligible, key=lambda v: self.eligible[v])
        except (TypeError, ValueError) as e:
            raise ValueError(
                f"Can't pick the freshest version{_of(self.key)}: its versions don't share "
                f"an order ({e}). Pin a version."
            ) from e

    @property
    def latest(self) -> str | None:
        """The most recently archived eligible version, or None if no archive times are
        known. Versions without an archive time (library-era) never are."""
        dated = {
            v: _utc(t)
            for v in self.eligible
            if (t := (self.archived or {}).get(v)) is not None
        }
        return max(dated, key=lambda v: dated[v]) if dated else None

    def log_skipped(self, what: str = "Versions") -> None:
        if self.skipped:
            logger.warning(
                f"{what}{_of(self.key)}: skipping "
                + "; ".join(f"{v} ({why})" for v, why in sorted(self.skipped.items()))
            )


def _of(key: str) -> str:
    return f" of {key}" if key else ""


def eligibility(
    versions: Iterable[str],
    *,
    key: str = "",
    archived: ArchiveTimes | Callable[[], ArchiveTimes] | None = None,
    scheme: str | None = None,
) -> Eligibility:
    """Sort a dataset's versions into those `latest` and `freshest` choose from and those they
    skip:

    - A version that doesn't parse is skipped.
    - With a declared `scheme` (an ingest template's `version_scheme:`), only versions that
      scheme parses are eligible.
    - Otherwise only versions in the same scheme as the most recently archived parseable
      version are, so a dataset that moved from dates to `23v2` compares only the latter. That
      needs archive times (`archived`: {version: when}, or a function returning them, called
      only when the versions are in more than one scheme). Without them, the scheme whose
      newest version has the latest calendar year is used; a tie is an error.

    LookupError when there are no versions; ValueError when none is eligible, or the scheme to
    compare in can't be told."""
    strings = list(versions)
    if not strings:
        raise LookupError(f"No versions{_of(key)}")
    declared = registered_scheme(scheme) if scheme else None
    names = (
        scheme_name(declared)
        if declared
        else ", ".join(scheme_name(s.scheme) for s in schemes())
    )

    parsed: dict[str, Version] = {}
    skipped: dict[str, str] = {}
    for v in strings:
        try:
            p = declared.try_parse(v) if declared else parse(v)
        except ValueError:
            p = None
        if p is None:
            skipped[v] = (
                f"not a {names} version (declared)"
                if declared
                else f"doesn't parse under any version scheme ({names})"
            )
        else:
            parsed[v] = p
    if not parsed:
        raise ValueError(
            f"No eligible versions{_of(key)}: none of {sorted(strings)} "
            + (
                f"is a {names} version, its declared scheme."
                if declared
                else f"parse ({names})."
            )
            + " Register a scheme for them (dcpy.lifecycle.versions.register_scheme; DCP's are "
            "registered by dcpy.gde.setup()), or pin a version."
        )

    times: ArchiveTimes | None = archived if isinstance(archived, Mapping) else None
    by_scheme: dict[type[Version], list[str]] = {}
    for v, p in parsed.items():
        by_scheme.setdefault(type(p), []).append(v)
    if declared:
        chosen = declared
    elif len(by_scheme) == 1:
        chosen = next(iter(by_scheme))
    else:
        if times is None and callable(archived):
            times = archived()
        chosen, reason = _reference_scheme(parsed, by_scheme, times, key)
        for other, vs in by_scheme.items():
            if other is not chosen:
                for v in vs:
                    skipped[v] = f"a {scheme_name(other)} version; {reason}"
                    del parsed[v]
    return Eligibility(
        key=key,
        scheme=chosen,
        declared=declared is not None,
        eligible=parsed,
        skipped=skipped,
        archived=times,
    )


def _reference_scheme(
    parsed: dict[str, Version],
    by_scheme: dict[type[Version], list[str]],
    times: ArchiveTimes | None,
    key: str,
) -> tuple[type[Version], str]:
    """The scheme to compare in when versions are in several: that of the most recently
    archived parseable version, or, without archive times, the one whose newest version has the
    latest calendar year. With the reason, for the versions it rules out."""
    dated = {v: _utc(t) for v in parsed if (t := (times or {}).get(v)) is not None}
    if dated:
        newest = max(dated, key=lambda v: dated[v])
        chosen = type(parsed[newest])
        return chosen, f"{newest}, archived most recently, is {scheme_name(chosen)}"

    years: dict[type[Version], int | None] = {}
    for s, vs in by_scheme.items():
        try:
            years[s] = max(parsed[v] for v in vs).calendar_year
        except (TypeError, ValueError):
            years[s] = None
    known = {s: y for s, y in years.items() if y is not None}
    top = max(known.values(), default=None)
    leaders = [s for s, y in known.items() if y == top]
    if len(leaders) != 1 or len(known) != len(years):
        raise ValueError(
            f"Versions{_of(key)} are in several schemes "
            f"({', '.join(scheme_name(s) for s in by_scheme)}), and which was archived last "
            "isn't known here, nor does one scheme's newest version fall in a later year. "
            "Declare a version_scheme in the ingest template, or pin a version."
        )
    chosen = leaders[0]
    return chosen, f"{scheme_name(chosen)} versions run to a later year ({top})"


def freshest(
    versions: Iterable[str],
    *,
    key: str = "",
    archived: ArchiveTimes | Callable[[], ArchiveTimes] | None = None,
    scheme: str | None = None,
) -> str:
    """The highest eligible version by version order (see `eligibility`): the input string, not
    a relabel. Skipped versions are logged."""
    e = eligibility(versions, key=key, archived=archived, scheme=scheme)
    e.log_skipped("Freshest version")
    return e.freshest


def latest(archived: ArchiveTimes, *, key: str = "", scheme: str | None = None) -> str:
    """The most recently archived eligible version (see `eligibility`), from
    {version: archive time}. LookupError when no eligible version has an archive time."""
    e = eligibility(archived, key=key, archived=archived, scheme=scheme)
    e.log_skipped("Latest version")
    if (found := e.latest) is None:
        raise LookupError(
            f"Can't tell which version{_of(key)} was archived last: none of "
            f"{sorted(e.eligible)} has an archive time"
        )
    return found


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


def release_of(version: str, versions_list: list[str]) -> list[str]:
    """`version`'s release and its patches among `versions_list`, oldest first, by version
    order. Versions that don't parse are left out.

    26v2.1 in [26v2, 26v2.1, 26v2.1.1, junk] -> [26v2.1, 26v2.1.1]"""
    base = parse(version).base
    found: list[tuple[Version, str]] = []
    for v in versions_list:
        try:
            parsed = parse(v)
        except ValueError:
            continue
        if type(parsed) is type(base) and parsed.base == base:
            found.append((parsed, v))
    return [v for _, v in sorted(found, key=lambda pair: pair[0])]


def next_patch(version: str, versions_list: list[str]) -> str:
    """The patch of `version`'s release after the newest one in `versions_list`: 26v2.1 with
    26v2.1 and 26v2.1.1 published -> 26v2.1.2. Patches are never on a product's grid, but
    they're valid versions."""
    same = release_of(version, versions_list) or [version]
    return bump(same[-1], VersionSubType.patch, 1).label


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


def successors(
    version: str | Version, cadence: Cadence | None = None
) -> Iterator[Version]:
    """The versions after `version`, in order, without end (see Version.next)."""
    v = parse(version) if isinstance(version, str) else version
    while True:
        v = v.next(cadence)
        yield v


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
