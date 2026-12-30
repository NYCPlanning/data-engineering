"""Datasets with versions `latest` and `freshest` skip (see versions.eligibility), recipe inputs
first: which versions, why, and which recipes would resolve the dataset's freshest version. And
each product that declares a version_scheme in its product metadata: its published versions
outside the scheme, and those off its cadence's grid (a patch of a grid version isn't).

Archived versions come from one listing per store: the connector's, or one an installed package
provides through the `dcpy.lifecycle.version_listings` entry point group (dcpy-services' catalog,
when it's configured):

    [project.entry-points."dcpy.lifecycle.version_listings"]
    catalog = "my.package.module:archived_versions"

A provider takes a store's registry name and returns {dataset: {version: archived at}}, or None
to leave that store to the connector."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date, datetime
from importlib.metadata import entry_points
from pathlib import Path
from typing import Any

from dcpy.configuration import PRODUCTS_DIR
from dcpy.connectors import ingest_datastore
from dcpy.lifecycle import (
    config,
    connectivity,
    dataset_versions,
    product_versions,
    versions,
)
from dcpy.lifecycle.builds import plan
from dcpy.lifecycle.builds.models import RecipeInputsVersionStrategy
from dcpy.lifecycle.connector_registry import connectors
from dcpy.utils.logging import logger

LISTINGS_ENTRY_POINT_GROUP = "dcpy.lifecycle.version_listings"

Archived = dict[str, dict[str, datetime | None]]
Listing = Callable[[str], "Archived | None"]


@dataclass
class RecipeInput:
    recipe: str  # product/recipe file stem, e.g. facilities/recipe
    source: str
    key: str
    unpinned: bool  # planning resolves the dataset's freshest version
    file_type: ingest_datastore.DatasetType | None = None


@dataclass
class FileTypeGap:
    """The freshest version has no file of the type recipes ask of it, so planning fails."""

    recipes: list[str]
    message: str


@dataclass
class DatasetVersionHealth:
    source: str
    key: str
    skipped: dict[str, str] = field(default_factory=dict)  # version: why
    freshest: str | None = None
    scheme: str | None = None
    declared: bool = False
    error: str | None = None  # no eligible version, or the scheme can't be told
    missing: bool = False  # no versions in the store at all: not a version problem
    unpinned_in: list[str] = field(default_factory=list)  # recipes resolving freshest
    pinned_in: list[str] = field(default_factory=list)
    file_type_gaps: list[FileTypeGap] = field(default_factory=list)

    @property
    def is_recipe_input(self) -> bool:
        return bool(self.unpinned_in or self.pinned_in)

    @property
    def affects_recipes(self) -> bool:
        """An unpinned recipe input whose freshest version skips something, or has none."""
        return bool(self.unpinned_in)


@dataclass
class ProductVersionHealth:
    """A product that declares a version_scheme, and its published versions."""

    product: str
    scheme: str
    cadence: str | None = None
    published: int = 0  # published versions listed
    outside_scheme: list[str] = field(default_factory=list)
    off_grid: list[str] = field(
        default_factory=list
    )  # in the scheme, not on the cadence, nor a patch of a version on it
    grid: int | None = (
        None  # versions on its grid (product_versions.grid); None: no rule
    )
    error: str | None = None  # the listing failed, or the scheme isn't registered


@dataclass
class VersionHealthReport:
    datasets: list[DatasetVersionHealth]  # only those with skipped versions or an error
    checked: int  # datasets checked
    missing: list[DatasetVersionHealth]  # recipe inputs with no versions in their store
    listings: dict[str, str]  # store: where its versions were listed from
    warnings: list[str] = field(default_factory=list)
    products: list[ProductVersionHealth] = field(default_factory=list)

    @property
    def recipe_inputs(self) -> list[DatasetVersionHealth]:
        return [d for d in self.datasets if d.is_recipe_input]


def recipe_inputs(
    products_dir: Path = PRODUCTS_DIR,
) -> tuple[list[RecipeInput], list[str]]:
    """Every recipe's inputs (products/*/recipe*.yml, not lock files), and a warning for each
    recipe that doesn't load."""
    inputs: list[RecipeInput] = []
    warnings: list[str] = []
    for path in sorted(products_dir.glob("*/recipe*.yml")):
        if path.name.endswith(".lock.yml"):
            continue
        name = f"{path.parent.name}/{path.stem}"
        try:
            recipe = plan.recipe_from_yaml(path, render_templates=False)
        except Exception as e:
            warnings.append(f"recipe {name} didn't load: {type(e).__name__}: {e}")
            continue
        copies_release = (
            recipe.inputs.missing_versions_strategy
            == RecipeInputsVersionStrategy.copy_freshest_release
        )
        for ds in recipe.inputs.datasets:
            unpinned = ds.version_env_var is None and (
                ds.version == versions.FRESHEST
                or (ds.version is None and not copies_release)
            )
            inputs.append(
                RecipeInput(name, ds.source or "", ds.id, unpinned, ds.file_type)
            )
    return inputs, warnings


def _provided_listing(store: str) -> tuple[Archived, str] | None:
    for ep in entry_points(group=LISTINGS_ENTRY_POINT_GROUP):
        try:
            listed = ep.load()(store)
        except Exception as e:
            logger.warning(f"Version listing {ep.name} failed for {store}: {e}")
            continue
        if listed is not None:
            return listed, ep.name
    return None


def _health(
    source: str,
    key: str,
    listed: list[str],
    archived: dict[str, datetime | None] | Callable | None,
    scheme: str | None,
) -> DatasetVersionHealth:
    health = DatasetVersionHealth(source=source, key=key)
    if not listed:
        health.missing = True
        return health
    try:
        e = versions.eligibility(listed, key=key, archived=archived, scheme=scheme)
    except (LookupError, ValueError) as err:
        health.error = str(err)
        health.declared = scheme is not None
        health.scheme = scheme
        return health
    health.skipped = e.skipped
    health.scheme = versions.scheme_name(e.scheme)
    health.declared = e.declared
    try:
        health.freshest = e.freshest
    except ValueError as err:
        health.error = str(err)
    return health


def _file_type_gaps(
    connector: ingest_datastore.Connector,
    health: DatasetVersionHealth,
    by_dataset: dict[tuple[str, str], list[RecipeInput]],
) -> list[FileTypeGap]:
    """What planning would fail on: per file type the unpinned recipe inputs ask of the
    dataset (None: any of plan's preferences), whether its freshest version has one."""
    asks: dict[ingest_datastore.DatasetType | None, set[str]] = {}
    for i in by_dataset.get((health.source, health.key), []):
        if i.unpinned:
            asks.setdefault(i.file_type, set()).add(i.recipe)
    gaps = []
    for file_type, recipes in asks.items():
        try:
            message = dataset_versions.missing_file_type(
                connector,
                health.key,
                health.freshest or "",
                file_type=file_type,
                preferences=plan.RECIPE_FILE_TYPE_PREFERENCE,
                source=health.source,
            )
        except Exception as e:
            message = f"file types weren't read: {type(e).__name__}: {e}"
        if message:
            gaps.append(FileTypeGap(sorted(recipes), message))
    return gaps


def check(
    *,
    stores: list[str] | None = None,
    products_dir: Path = PRODUCTS_DIR,
    template_dir: Path | None = None,
    use_provided_listings: bool = True,
    check_products: bool = True,
) -> VersionHealthReport:
    """Check every dataset in `stores` (default: the store builds read recipe inputs from),
    plus every recipe input from any other store. Lists each ingest store once; a store that
    isn't one (e.g. published products) is listed per recipe input. With `check_products`,
    also each product that declares a version_scheme (check_product_versions)."""
    default_store = config.connector_name("builds", "default_recipes_connector")
    stores = stores or [default_store]
    inputs, warnings = recipe_inputs(products_dir)
    declared = dataset_versions.declared_schemes(
        template_dir or connectivity.template_directory()
    )

    by_dataset: dict[tuple[str, str], list[RecipeInput]] = {}
    for i in inputs:
        by_dataset.setdefault((i.source or default_store, i.key), []).append(i)

    all_stores = list(dict.fromkeys([*stores, *(s for s, _ in by_dataset)]))
    results: list[DatasetVersionHealth] = []
    listings: dict[str, str] = {}
    for store in all_stores:
        if store not in connectors.list_registered():
            warnings.append(f"store {store} isn't a registered connector; skipped")
            continue
        connector: Any = connectors[store]  # lists versions, whatever its type
        input_keys = sorted(k for s, k in by_dataset if s == store)
        if isinstance(connector, ingest_datastore.Connector):
            provided = _provided_listing(store) if use_provided_listings else None
            if provided:
                archived, listings[store] = provided
            else:
                archived = connector.list_archived_versions()
                listings[store] = "connector listing"
            keys = sorted({*archived, *input_keys}) if store in stores else input_keys
            for key in keys:
                if key not in archived:
                    results.append(DatasetVersionHealth(store, key, missing=True))
                    continue
                results.append(
                    _health(
                        store,
                        key,
                        sorted(archived[key]),
                        archived[key],
                        declared.get(key),
                    )
                )
        else:
            listings[store] = "connector listing, per recipe input"
            for key in input_keys:
                try:
                    listed = connector.list_versions(key)
                except Exception as e:
                    results.append(
                        DatasetVersionHealth(
                            store, key, error=f"{type(e).__name__}: {e}"
                        )
                    )
                    continue
                results.append(
                    _health(
                        store, key, listed, None, product_versions.declared_scheme(key)
                    )
                )

    for r in results:
        for i in by_dataset.get((r.source, r.key), []):
            (r.unpinned_in if i.unpinned else r.pinned_in).append(i.recipe)
        r.unpinned_in = sorted(set(r.unpinned_in))
        r.pinned_in = sorted(set(r.pinned_in))

    for r in results:
        connector = (
            connectors[r.source] if r.source in connectors.list_registered() else None
        )
        if r.freshest and isinstance(connector, ingest_datastore.Connector):
            r.file_type_gaps = _file_type_gaps(connector, r, by_dataset)

    flagged = [
        r
        for r in results
        if not r.missing and (r.skipped or r.error or r.file_type_gaps)
    ]
    flagged.sort(
        key=lambda r: (not r.affects_recipes, not r.is_recipe_input, r.source, r.key)
    )
    product_health: list[ProductVersionHealth] = []
    if check_products:
        try:
            product_health = check_product_versions()
        except Exception as e:
            warnings.append(
                f"product versions weren't checked: {type(e).__name__}: {e}"
            )
    return VersionHealthReport(
        datasets=flagged,
        checked=len(results),
        missing=[r for r in results if r.missing],
        listings=listings,
        warnings=warnings,
        products=product_health,
    )


def check_product_versions(
    store: str | None = None,
    metadata_dir: Path | None = None,
    today: date | None = None,
) -> list[ProductVersionHealth]:
    """Each product that declares a version_scheme: its published versions (in `store`,
    default the store builds publish to) outside the scheme, and off its cadence's grid, and
    how many versions its grid has (as of `today`)."""
    store = store or config.connector_name("builds", "default_published_connector")
    connector: Any = connectors[store]
    checked = []
    for name, pv in sorted(product_versions.declared(metadata_dir).items()):
        health = ProductVersionHealth(
            product=name,
            scheme=pv.scheme_name or "",
            cadence=pv.cadence.label if pv.cadence else None,
        )
        checked.append(health)
        try:
            _ = pv.scheme  # ValueError if it isn't registered
            listed = connector.list_versions(name)
            health.published = len(listed)
            health.outside_scheme = pv.outside_scheme(listed)
            health.off_grid = pv.off_grid(listed)
            try:
                health.grid = len(pv.grid(listed, today))
            except ValueError:  # no successor rule, e.g. major_minor without a cadence
                pass
        except Exception as e:
            health.error = f"{type(e).__name__}: {e}"
    return checked
