"""A product's versioning, from its product metadata (`product-metadata/products/<name>/
metadata.yml`):

    version_scheme: major_minor  # a registered version scheme's name
    cadence:                     # optional: how often it releases
      per_year: 4                # majors a year: v1 in Q1 .. v4 in Q4
      minors: 2                  # each followed by .1 and .2: one version a month

`cadence: monthly` and `cadence: quarterly` are shorthand for `{per_year: 12}` and
`{per_year: 4}`. From these: the grid of versions a product is expected to have
(`expected_versions`, `upcoming_versions`), the cycle a version is for (`cycle`: a month or a
quarter, e.g. 26v2.1 is 2026-05), and the check that a version is in the scheme
(`validate_version`), which planning and publishing run. A patch (26v2.1.1) is in the scheme but
off the grid; its cycle is its base version's.

Only the two fields are read, straight from each product's metadata.yml, so this doesn't load
the rest of the product metadata."""

from __future__ import annotations

import functools
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import jinja2
import yaml

from dcpy.lifecycle import config, versions
from dcpy.product_metadata.models.metadata.org import Cadence

METADATA_FILE = "metadata.yml"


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

    def grid(self, year: int) -> list[versions.Version]:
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
        parsed = self.parse(version)
        year = parsed.calendar_year
        return year is not None and parsed in self.grid(year)

    def off_grid(self, listed: Iterable[str]) -> list[str]:
        """Versions in the scheme that aren't on the cadence's grid (patches, extra minors).
        None without a cadence."""
        if self.cadence is None:
            return []
        return sorted(v for v in listed if self.in_scheme(v) and not self.on_grid(v))

    def expected_versions(self, years: Iterable[int]) -> list[str]:
        """Every version the cadence expects over `years`, oldest first."""
        return [v.label for year in sorted(years) for v in self.grid(year)]

    def upcoming_versions(self, n: int, today: date | None = None) -> list[str]:
        """The next `n` expected versions: the one whose cycle `today` falls in, then the ones
        after it. Empty without a cadence."""
        if self.cadence is None or n <= 0:
            return []
        today = today or date.today()
        upcoming: list[str] = []
        year = today.year
        while len(upcoming) < n:
            for v in self.grid(year):
                cycle = self.cycle(v)
                if cycle is not None and cycle.end > today:
                    upcoming.append(v.label)
                    if len(upcoming) == n:
                        break
            year += 1
        return upcoming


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


def upcoming_versions(product: str, n: int, today: date | None = None) -> list[str]:
    return versioning(product).upcoming_versions(n, today)


def cycle(product: str, version: str) -> versions.Cycle | None:
    return versioning(product).cycle(version)
