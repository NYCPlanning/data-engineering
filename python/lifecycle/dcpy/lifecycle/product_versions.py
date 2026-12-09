"""A product's versioning, from its product metadata (`product-metadata/products/<name>/
metadata.yml`):

    version_scheme: major_minor  # a registered version scheme's name
    cadence:                     # optional: how often it releases
      per_year: 4                # majors a year: v1 in Q1 .. v4 in Q4
      minors: 2                  # each followed by .1 and .2: one version a month
      ahead: 1                   # the grid runs this many versions past today's (default 1)

`cadence: monthly` and `cadence: quarterly` are shorthand for `{per_year: 12}` and
`{per_year: 4}`. From these: a version's successors (`next`, `successors`: the scheme's rule,
with the cadence where the scheme needs one), the grid of versions a product is expected to have
(`grid`: from its first published version through today's, plus `ahead`), the cycle a version
is for (`cycle`: a month or a quarter, e.g. 26v2.1 is 2026-05), and the check that a version is
in the scheme (`validate_version`), which planning and publishing run. A patch (26v2.1.1) is in
the scheme and isn't generated on the grid, but a patch of a grid version is valid: never
flagged off the cadence. Its cycle is its base version's.

Only the two fields are read, straight from each product's metadata.yml, so this doesn't load
the rest of the product metadata."""

from __future__ import annotations

import functools
import itertools
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import jinja2
import yaml

from dcpy.lifecycle import config, versions
from dcpy.product_metadata.models.metadata.org import Cadence

METADATA_FILE = "metadata.yml"
DEFAULT_AHEAD = 1
# A grid longer than this is a mistake (a first version decades back, a daily rhythm).
MAX_GRID = 1000


@dataclass(frozen=True)
class ProductVersioning:
    product: str
    scheme_name: str | None = None
    cadence: Cadence | None = None

    @property
    def declared(self) -> bool:
        return self.scheme_name is not None

    @property
    def scheme(self) -> type[versions.Version] | None:
        """The declared scheme. ValueError if it isn't registered."""
        return (
            versions.registered_scheme(self.scheme_name) if self.scheme_name else None
        )

    @property
    def label(self) -> str:
        if not self.scheme_name:
            return "no version_scheme declared"
        return self.scheme_name + (f", {self.cadence.label}" if self.cadence else "")

    def parse(self, version: str) -> versions.Version:
        """`version` in the declared scheme (or any registered one, when none is declared).
        ValueError if it isn't one."""
        scheme = self.scheme
        if scheme is None:
            return versions.parse(version)
        if (parsed := scheme.try_parse(version)) is None:
            raise ValueError(
                f"{version!r} isn't a {self.scheme_name} version, the version_scheme "
                f"{self.product}'s product metadata declares"
            )
        return parsed

    def in_scheme(self, version: str) -> bool:
        try:
            self.parse(version)
            return True
        except ValueError:
            return False

    def validate(self, version: str) -> None:
        """ValueError if a scheme is declared and `version` isn't in it."""
        if self.declared:
            self.parse(version)

    def outside_scheme(self, listed: Iterable[str]) -> list[str]:
        """The versions in `listed` that aren't in the declared scheme (none, undeclared)."""
        if not self.declared:
            return []
        return sorted(v for v in listed if not self.in_scheme(v))

    def cycle(self, version: str | versions.Version) -> versions.Cycle | None:
        """The month or quarter `version` is for. A major_minor version's comes from the
        cadence: with 4 majors a year and 2 minors each, 26v2 is 2026-04, 26v2.1 2026-05,
        26v2.2 2026-06. None when neither the scheme nor the cadence says, or the version is
        off the cadence (26v5 when there are 4 a year)."""
        parsed = self.parse(version) if isinstance(version, str) else version
        if isinstance(parsed, versions.MajorMinor):
            return self._major_minor_cycle(parsed)
        return parsed.cycle()

    def _major_minor_cycle(self, v: versions.MajorMinor) -> versions.Cycle | None:
        c = self.cadence
        if c is None or not (1 <= v.major <= c.per_year and v.minor <= c.minors):
            return None
        slot = (v.major - 1) * (c.minors + 1) + v.minor
        return versions.Cycle(
            year=v.calendar_year,
            month=1 + slot * c.months_per_release,
            months=c.months_per_release,
        )

    @property
    def ahead(self) -> int:
        return self.cadence.ahead if self.cadence else DEFAULT_AHEAD

    def next(self, version: str | versions.Version) -> versions.Version:
        """The version after `version`: the scheme's successor rule, with the cadence where the
        scheme needs one (major_minor, day dates). ValueError when it can't be told."""
        parsed = self.parse(version) if isinstance(version, str) else version
        return parsed.next(self.cadence)

    def successors(self, version: str | versions.Version) -> Iterator[versions.Version]:
        """The versions after `version`, in order, without end."""
        v = self.parse(version) if isinstance(version, str) else version
        while True:
            v = self.next(v)
            yield v

    def _start(self, v: versions.Version) -> date:
        """When `v`'s cycle starts, or its calendar year's when it has no cycle."""
        if (c := self.cycle(v)) is not None:
            return c.start
        if (year := v.calendar_year) is not None:
            return date(year, 1, 1)
        raise ValueError(f"{self.product}: {v.label} has no cycle or year to place it")

    def upcoming(
        self, version: str | versions.Version, today: date | None = None
    ) -> bool:
        """Whether `version`'s cycle (or calendar year) starts after `today`: one the grid
        runs ahead to."""
        v = self.parse(version) if isinstance(version, str) else version
        return self._start(v) > (today or date.today())

    def grid(self, published: Iterable[str], today: date | None = None) -> list[str]:
        """The versions `self.product` is expected to have, oldest first: from its first
        published version in the scheme, through the one whose cycle `today` falls in, plus
        `ahead` more. Never a patch: a patch published first starts the grid at the release it
        patches. Empty when nothing in the scheme is published. ValueError when the scheme has
        no successor rule for the product (e.g. major_minor without a cadence)."""
        if not self.declared:
            return []
        parsed = [p for v in published if (p := self._try_parse(v)) is not None]
        if not parsed:
            return []
        today = today or date.today()
        first = min(parsed).base
        found = [first]
        upcoming = int(self._start(first) > today)
        for v in itertools.islice(self.successors(first), MAX_GRID):
            if self._start(v) > today:
                if upcoming >= self.ahead:
                    return [f.label for f in found]
                upcoming += 1
            found.append(v)
        raise ValueError(
            f"{self.product}: the grid from {first.label} runs past {MAX_GRID} versions"
        )

    def _try_parse(self, version: str) -> versions.Version | None:
        try:
            return self.parse(version)
        except ValueError:
            return None

    def year_grid(self, year: int) -> list[versions.Version]:
        """The versions the cadence expects in calendar year `year`, in order. Empty without a
        cadence."""
        c = self.cadence
        scheme = self.scheme
        if c is None or scheme is None:
            return []
        if scheme is versions.MajorMinor:
            return [
                versions.MajorMinor(year=year % 100, major=major, minor=minor)
                for major in range(1, c.per_year + 1)
                for minor in range(c.minors + 1)
            ]
        if scheme is versions.Date and c.minors == 0 and c.per_year in (4, 12):
            if c.per_year == 4:  # 26Q1 .. 26Q4
                return [
                    versions.Date(
                        date(year, q * 3 - 2, 1),
                        format=versions.DateVersionFormat.quarter,
                    )
                    for q in range(1, 5)
                ]
            # the first of each month, as the first_of_month version strategy labels it
            return [
                versions.Date(date(year, m, 1), format=versions.DateVersionFormat.date)
                for m in range(1, 13)
            ]
        raise ValueError(
            f"{self.product}: no version grid for a {self.scheme_name} product with cadence "
            f"{c.label}"
        )

    def on_grid(self, version: str) -> bool:
        """`version` is on the cadence's grid, or patches a version that is (26v2.1.1 is valid
        wherever 26v2.1 is: patches aren't generated, but are never flagged)."""
        base = self.parse(version).base
        year = base.calendar_year
        return year is not None and base in self.year_grid(year)

    def off_grid(self, listed: Iterable[str]) -> list[str]:
        """Versions in the scheme that aren't on the cadence's grid, nor patch a version that
        is (an extra minor, 26v5 at 4 a year, and its patches). None without a cadence."""
        if self.cadence is None:
            return []
        return sorted(v for v in listed if self.in_scheme(v) and not self.on_grid(v))

    def expected_versions(self, years: Iterable[int]) -> list[str]:
        """Every version the cadence expects over `years`, oldest first."""
        return [v.label for year in sorted(years) for v in self.year_grid(year)]


def _metadata_dir(metadata_dir: Path | None) -> Path:
    path = metadata_dir or config.CONF["product_metadata"]["repo_path"]
    if path is None:
        raise ValueError("No product metadata directory configured")
    return Path(path).resolve()


def _read_product_file(path: Path) -> dict:
    # templated ({{ current_version_pluto }}): only version_scheme and cadence are read
    env = jinja2.Environment(undefined=jinja2.ChainableUndefined)
    return yaml.safe_load(env.from_string(path.read_text()).render()) or {}


@functools.cache
def _read_all(metadata_dir: Path) -> dict[str, ProductVersioning]:
    declared: dict[str, ProductVersioning] = {}
    for path in sorted((metadata_dir / "products").glob(f"*/{METADATA_FILE}")):
        text = path.read_text()
        if "version_scheme" not in text and "cadence" not in text:
            continue
        product = path.parent.name
        md = _read_product_file(path)
        cadence = md.get("cadence")
        try:
            declared[product] = ProductVersioning(
                product=product,
                scheme_name=md.get("version_scheme"),
                cadence=Cadence.model_validate(cadence) if cadence else None,
            )
        except ValueError as e:
            raise ValueError(f"{path}: {e}") from e
        if declared[product].cadence and not declared[product].scheme_name:
            raise ValueError(f"{path}: a cadence needs a version_scheme")
    return declared


def declared(metadata_dir: Path | None = None) -> dict[str, ProductVersioning]:
    """{product: versioning} for every product whose metadata declares a version_scheme."""
    return dict(_read_all(_metadata_dir(metadata_dir)))


def versioning(product: str, metadata_dir: Path | None = None) -> ProductVersioning:
    """`product`'s versioning; undeclared (no scheme, no cadence) when its metadata names
    none, or it has no metadata."""
    return declared(metadata_dir).get(product, ProductVersioning(product))


def declared_scheme(product: str, metadata_dir: Path | None = None) -> str | None:
    return versioning(product, metadata_dir).scheme_name


def validate_version(product: str, version: str) -> None:
    """ValueError if `product` declares a version_scheme and `version` isn't in it."""
    versioning(product).validate(version)


def expected_versions(product: str, years: Iterable[int]) -> list[str]:
    return versioning(product).expected_versions(years)


def grid(
    product: str, published: Iterable[str], today: date | None = None
) -> list[str]:
    """`product`'s grid (ProductVersioning.grid), given its published versions."""
    return versioning(product).grid(published, today)


def cycle(product: str, version: str) -> versions.Cycle | None:
    return versioning(product).cycle(version)
