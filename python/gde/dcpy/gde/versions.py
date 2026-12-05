"""DCP's capital budget version scheme: `24prelim`, `24exec`, `24adopt`, `24adopt.1`.

Registered in DCP's config (`version_schemes:` in dcpy.gde.config's gde.yml)."""

from __future__ import annotations

from dataclasses import dataclass
from enum import IntEnum

from dcpy.lifecycle.versions import Date, RegexSpmMatch, Version, VersionSubType


class CapitalBudgetRelease(IntEnum):
    prelim = 1
    exec = 2
    adopt = 3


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
