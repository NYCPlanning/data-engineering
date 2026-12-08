"""DCP's version schemes: capital budget (`24prelim`, `24exec`, `24adopt`, `24adopt.1`) and
Geosupport releases (`26a`).

Registered by dcpy.gde.setup() (dcpy.gde.registrations)."""

from __future__ import annotations

from dataclasses import dataclass
from enum import IntEnum

from dcpy.lifecycle.versions import (
    Cycle,
    Date,
    RegexSpmMatch,
    Version,
    VersionSubType,
)


class CapitalBudgetRelease(IntEnum):
    prelim = 1
    exec = 2
    adopt = 3

    @property
    def month(self) -> int:
        """The month of calendar year Y it's released in, for the budget of fiscal year Y+1
        (docs/glossary-capital-planning.md): Preliminary in January, Executive in April,
        Adopted in June."""
        return {
            CapitalBudgetRelease.prelim: 1,
            CapitalBudgetRelease.exec: 4,
            CapitalBudgetRelease.adopt: 6,
        }[self]


@dataclass
class CapitalBudget(Version):
    year: int
    release: CapitalBudgetRelease
    patch: int = 0

    @classmethod
    def try_parse(cls, v: str) -> CapitalBudget | None:
        match RegexSpmMatch(v):
            case r"^(\d{2})(adopt|exec|prelim)$" as m:
                return CapitalBudget(
                    year=int(m[1]),
                    release=CapitalBudgetRelease[m[2]],
                )
            case r"^(\d{2})(adopt|exec|prelim)\.(\d+)$" as m:
                return CapitalBudget(
                    year=int(m[1]),
                    release=CapitalBudgetRelease[m[2]],
                    patch=int(m[3]),
                )
            case _:
                return None

    @property
    def calendar_year(self) -> int:
        return self.year + 2000

    @property
    def release_name(self) -> str:
        return self.release.name

    def cycle(self) -> Cycle | None:
        """The month it's released in: `26prelim` is 2026-01, `26exec` 2026-04, `26adopt`
        2026-06 ("26" is the calendar year of release). A patch keeps its release's month."""
        return Cycle.of_month(self.calendar_year, self.release.month)

    @property
    def label(self) -> str:
        if self.patch == 0:
            return f"{self.year}{self.release_name}"
        else:
            return f"{self.year}{self.release_name}.{self.patch}"

    def bump(self, bump_type: VersionSubType | None, bump_by: int) -> CapitalBudget:
        match bump_type:
            case None:
                total_bumped_value = self.release + bump_by
                bumped_release = (total_bumped_value - 1) % 3 + 1
                bumped_year = self.year + ((total_bumped_value - 1) // 3)
                return CapitalBudget(
                    year=bumped_year, release=CapitalBudgetRelease(bumped_release)
                )
            case VersionSubType.patch:
                return CapitalBudget(
                    year=self.year, release=self.release, patch=self.patch + bump_by
                )
            case _:
                raise ValueError(f"Unsupported version format {self}")

    def __lt__(self, other) -> bool:
        match other:
            case CapitalBudget():
                return (self.year, self.release, self.patch) < (
                    other.year,
                    other.release,
                    other.patch,
                )
            case Date():
                self_year = self.year + 2000
                if self_year != other.date.year:
                    return self_year < other.date.year
                else:
                    raise ValueError(
                        "Cannot compare Date and CapitalBudget versions of the same year"
                    )
            case _:
                raise TypeError(f"Cannot compare Version with type '{type(other)}'")

    def __eq__(self, other) -> bool:
        match other:
            case CapitalBudget():
                return (self.year, self.release, self.patch) == (
                    other.year,
                    other.release,
                    other.patch,
                )
            case _:
                return False


@dataclass
class GeosupportRelease(Version):
    """A Geosupport/LION quarterly release: `26a` .. `26d` (two-digit year, release letter).

    DCP archives LION-derived datasets (address points, CSCL layers, ...) under these."""

    year: int
    release: str  # one lowercase letter

    @classmethod
    def try_parse(cls, v: str) -> GeosupportRelease | None:
        match RegexSpmMatch(v):
            case r"^(\d{2})([a-zA-Z])$" as m:
                return GeosupportRelease(year=int(m[1]), release=m[2].lower())
            case _:
                return None

    @property
    def calendar_year(self) -> int:
        return self.year + 2000

    @property
    def label(self) -> str:
        return f"{self.year:02d}{self.release}"

    def cycle(self) -> Cycle | None:
        """A release per quarter: 26a is 2026 Q1 .. 26d is 2026 Q4."""
        quarter = ord(self.release) - ord("a") + 1
        return Cycle.of_quarter(self.calendar_year, quarter) if quarter <= 4 else None

    def bump(self, bump_type: VersionSubType | None, bump_by: int) -> GeosupportRelease:
        raise ValueError(f"Geosupport release {self.label} can't be bumped")

    def __lt__(self, other) -> bool:
        match other:
            case GeosupportRelease():
                return (self.year, self.release) < (other.year, other.release)
            case Version() if (other_year := other.calendar_year) is not None:
                if self.calendar_year != other_year:
                    return self.calendar_year < other_year
                raise ValueError(
                    f"Cannot compare GeosupportRelease and {type(other).__name__} "
                    "versions of the same year"
                )
            case _:
                raise TypeError(f"Cannot compare Version with type '{type(other)}'")

    def __eq__(self, other) -> bool:
        match other:
            case GeosupportRelease():
                return (self.year, self.release) == (other.year, other.release)
            case _:
                return False
