"""`dcpy doctor`: one health report for this process's config, made of sections.

Setup and Connectors come from dcpy-connectors' generic report. Other packages add theirs with
`register_section`, called at import of a module the CLI imports."""

import importlib.metadata
from collections.abc import Callable
from dataclasses import dataclass

import typer
from pydantic import ValidationError

import dcpy.product_metadata.models.metadata.product as md
from dcpy.connectors import checks, doctor
from dcpy.connectors.doctor import Section
from dcpy.connectors.registry import ConnectorRegistry
from dcpy.lifecycle import (
    config,
    connectivity,
    product_metadata,
    product_versions,
    setup,
    versions,
)
from dcpy.lifecycle.connector_registry import connectors
from dcpy.lifecycle.launch import choices
from dcpy.lifecycle.scripts import version_health
from dcpy.lifecycle.stores.models import LAYOUT, builds_bucket
from dcpy.product_metadata.models.metadata.org import OrgMetadata


@dataclass(frozen=True)
class Options:
    network: bool = False
    products: bool = False
    versions: bool = False


SectionFn = Callable[[Options], Section | None]  # None: nothing to report

_sections: list[SectionFn] = []


def register_section(fn: SectionFn) -> SectionFn:
    """Add a section to the report, after those already registered. Usable as a decorator."""
    _sections.append(fn)
    return fn


def setup_section() -> Section:
    """The setups that ran, running DCPY_SETUP first if none has (as any registry's first use
    would)."""
    try:
        setup.ensure()
    except setup.SetupError as e:
        section = doctor.setup_section(setup.describe(), setup.HINT)
        section.fail(str(e))
        return section
    return doctor.setup_section(setup.describe(), setup.HINT)


register_section(lambda _: setup_section())
register_section(lambda _: doctor.connectors_section(connectors))


def _builds_location() -> str:
    """Where builds are: `<bucket>/` or `<bucket>/builds/`."""
    folder = LAYOUT.builds_folder
    return "/".join(p for p in (builds_bucket() or "<unset>", folder) if p) + "/"


def stores_section() -> Section:
    """The connector each stage uses for its stores (builds, drafts, ingest archives, ...),
    and the dcpy packages installed: a house package's connectors only exist when it is."""
    section = Section("Stores")
    names = sorted(connectors.list_registered())
    missing = 0
    for (stage, key), env_var in config.CONNECTOR_ENV_VARS.items():
        name = config.connector_name(stage, key)
        store = f"{stage}.{key.removeprefix('default_').removesuffix('_connector')}"
        if name in names:
            section.info(f"{store}: {name} ({env_var})")
        else:
            missing += 1
            section.warn(f"{store}: {name} isn't registered (set {env_var} or add it)")
    section.summary = (
        f"{len(config.CONNECTOR_ENV_VARS) - missing} of "
        f"{len(config.CONNECTOR_ENV_VARS)} registered"
    )
    packages = sorted(
        f"{name} {dist.version}"
        for dist in importlib.metadata.distributions()
        if (name := dist.metadata["Name"] or "").startswith("dcpy-")
    )
    section.info(f"dcpy packages: {', '.join(packages)}")
    section.info(
        f"stores outside {_builds_location()} are immutable: no overwrites or deletes; "
        "overwrite only via ingest --overwrite"
    )
    return section


register_section(lambda _: stores_section())


def version_schemes_section() -> Section:
    """The schemes version strings are parsed with, in the order they're tried, and the setup
    that registered each."""
    section = Section("Version schemes")
    try:
        registered = versions.schemes()
    except Exception as e:
        section.fail(f"{type(e).__name__}: {e}")
        return section
    for i, scheme in enumerate(registered, 1):
        origin = scheme.origin or "lifecycle default: no scheme registered"
        # the name is what an ingest template's version_scheme: uses
        name = versions.scheme_name(scheme.scheme)
        section.info(f"{i}. {name}: {scheme.path} ({origin})")
    section.summary = ", ".join(s.scheme.__name__ for s in registered)
    # products' declared schemes and cadences (their product metadata)
    try:
        declared = product_versions.declared()
    except Exception as e:
        section.warn(f"product version schemes didn't load: {doctor._first_line(e)}")
        return section
    names = {versions.scheme_name(s.scheme) for s in registered}
    for name, pv in sorted(declared.items()):
        text = f"product {name}: {pv.label}"
        if pv.scheme_name not in names:
            # only that product's planning and publishing fail
            section.warn(
                f"{text}: {pv.scheme_name} isn't a registered version scheme; planning "
                "and publishing it will fail"
            )
        else:
            section.info(text)
    return section


register_section(lambda _: version_schemes_section())


def build_engines_section() -> Section:
    """The registered build engines (dcpy.lifecycle.builds.engine), without building them:
    an engine connects when it's built."""
    from dcpy.lifecycle.builds import engine as build_engine

    section = Section("Build engines")
    registered = build_engine.registered()
    names = [r.name for r in registered]
    for r in registered:
        factory = (
            f"{r.factory.__module__}:{getattr(r.factory, '__qualname__', r.factory)}"
        )
        section.info(f"{r.name}: {factory} ({r.origin or 'no origin'})")
    for name in (build_engine.POSTGRES, build_engine.DUCKDB):
        if name not in names:
            section.warn(f"{name} isn't registered: builds that use it can't export")
    section.summary = ", ".join(names) or "none"
    return section


register_section(lambda _: build_engines_section())


def connectivity_section(options: Options) -> Section | None:
    """With --network only: every connector's check(), and every host our ingest templates and
    distribution destinations reach (DNS, TCP, HTTPS)."""
    if not options.network:
        return None
    hosts = connectivity.source_hosts()
    host_results = connectivity.check_source_hosts(hosts)
    return doctor.connectivity_section(
        checks.check_connectors(connectors),
        [(f"{h.host}:{h.port}", h.used_by, result) for h, result in host_results],
    )


register_section(connectivity_section)


def launch_choices_section() -> Section:
    """Whether the launch forms' choices can be listed: products, templates, product metadata.
    A warning, not a failure: runs still work, the forms lose their pickers."""
    section = Section("Launch choices")
    listers: dict[str, Callable[[], list[str]]] = {
        "products": choices.products,
        "ingest templates": choices.ingest_templates,
    }
    counts = []
    for name, lister in listers.items():
        try:
            n = len(lister())
        except Exception as e:
            section.warn(f"{name}: can't list them: {type(e).__name__}: {e}")
            continue
        if n:
            section.info(f"{name}: {n}")
        else:
            section.warn(f"{name}: {n}")
        counts.append(f"{n} {name}")
    section.summary = ", ".join(counts)
    return section


register_section(lambda _: launch_choices_section())


def storage_destinations_section(
    org_md: OrgMetadata, registry: ConnectorRegistry
) -> Section:
    """Each `type: storage` destination in product metadata: its config parses, and the
    connector it names is registered."""
    section = Section("Storage destinations")
    registered = set(registry.list_registered())
    found = 0
    for product in org_md.metadata.products:
        try:
            destinations = org_md.product(product).all_destinations()
        except Exception as e:
            section.warn(f"{product}: metadata didn't load: {doctor._first_line(e)}")
            continue
        for d in destinations:
            if d["destination_type"] != md.STORAGE_DESTINATION_TYPE:
                continue
            found += 1
            key = d["destination_path"]
            try:
                config = md.StorageDestination.model_validate(d["custom"])
            except ValidationError as e:
                section.fail(f"{key}: {doctor._first_line(e)}")
                continue
            if config.connector in registered:
                section.info(f"{key}: {config.connector}, {config.path}")
            else:
                section.fail(f"{key}: connector {config.connector!r} isn't registered")
    section.summary = f"{found} found"
    return section


def _storage_destinations(options: Options) -> Section:
    if not options.products:
        # loading all product metadata takes seconds; doctor runs at startup
        return Section("Storage destinations", summary="skipped: use --products")
    try:
        org_md = product_metadata.load(version="doctor")
    except Exception as e:
        section = Section("Storage destinations")
        section.warn(f"product metadata didn't load: {doctor._first_line(e)}")
        return section
    return storage_destinations_section(org_md, connectors)


register_section(_storage_destinations)


def version_health_section(report: version_health.VersionHealthReport) -> Section:
    """Datasets whose latest/freshest skip versions (unparseable, or in another scheme), recipe
    inputs first. A recipe input planning resolves (unpinned) with no eligible version fails;
    one with skipped versions warns; the rest are info. An unpinned input whose freshest
    version has no file of the type the recipe asks for fails: planning would."""
    section = Section("Version health")
    for warning in report.warnings:
        section.warn(warning)
    for d in report.datasets:
        for gap in d.file_type_gaps:
            section.fail(
                f"{d.source}/{gap.message}; unpinned in {', '.join(gap.recipes)}"
            )
        if not (d.skipped or d.error):
            continue
        skipped = "; ".join(f"{v} ({why})" for v, why in sorted(d.skipped.items()))
        scheme = f"{d.scheme}{', declared' if d.declared else ''}" if d.scheme else ""
        text = f"{d.source}/{d.key}" + (f" [{scheme}]" if scheme else "")
        text += f": freshest {d.freshest}" if d.freshest else ""
        text += f"; skips {skipped}" if skipped else ""
        text += f"; {d.error}" if d.error else ""
        if d.unpinned_in:
            text += f"; unpinned in {', '.join(d.unpinned_in)}"
        if d.pinned_in:
            text += f"; pinned in {', '.join(d.pinned_in)}"
        if d.affects_recipes and d.error:
            section.fail(text)
        elif d.affects_recipes:
            section.warn(text)
        else:
            section.info(text)
    for p in report.products:
        text = f"product {p.product} [{p.scheme}" + (
            f", {p.cadence}]" if p.cadence else "]"
        )
        if p.error:
            section.warn(f"{text}: {p.error}")
            continue
        text += f": {p.published} published"
        if p.grid is not None:
            text += f", grid {p.grid}"
        if p.off_grid:
            text += f"; off the cadence: {', '.join(p.off_grid)}"
        if p.outside_scheme:
            section.warn(f"{text}; outside the scheme: {', '.join(p.outside_scheme)}")
        else:
            section.info(text)
    if report.missing:
        section.info(
            f"{len(report.missing)} recipe inputs have no versions in their store: "
            + ", ".join(f"{d.source}/{d.key}" for d in report.missing)
        )
    affected = sum(d.affects_recipes for d in report.datasets if d.skipped or d.error)
    gaps = sum(len(d.file_type_gaps) for d in report.datasets)
    listed = ", ".join(f"{s}: {how}" for s, how in report.listings.items())
    section.summary = (
        f"{len(report.datasets)} of {report.checked} datasets skip versions or have none "
        f"eligible, {affected} unpinned recipe inputs among them; {gaps} freshest versions "
        f"lack a recipe's file type ({listed})"
    )
    if report.products:
        outside = sum(bool(p.outside_scheme) for p in report.products)
        section.summary += (
            f"; {len(report.products)} products declare a version scheme, {outside} with "
            "published versions outside it"
        )
    return section


def _version_health(options: Options) -> Section:
    if not options.versions:
        # lists every dataset's versions in the recipes store
        return Section("Version health", summary="skipped: use --versions")
    return version_health_section(version_health.check())


register_section(_version_health)


def run(options: Options) -> list[Section]:
    sections = []
    for fn in _sections:
        try:
            section = fn(options)
            if section is not None:
                sections.append(section)
        except Exception as e:
            # one broken section shouldn't hide the others
            failed = Section(getattr(fn, "__name__", "section"))
            failed.fail(f"the check itself failed: {type(e).__name__}: {e}")
            sections.append(failed)
    return sections


def cli(
    verbose: bool = typer.Option(
        False, "-v", "--verbose", help="Show every check, not just problems"
    ),
    network: bool = typer.Option(
        False,
        "--network",
        help="Check connectivity: each connector's check(), and DNS/TCP/HTTPS to every host "
        "our ingest templates and distribution destinations reach",
    ),
    products: bool = typer.Option(
        False,
        "--products",
        help="Load product metadata and check its storage destinations (a few seconds)",
    ),
    versions: bool = typer.Option(
        False,
        "--versions",
        help="List the recipes store's versions and report datasets whose latest/freshest "
        "skip some (unparseable, or in another scheme), recipe inputs first",
    ),
):
    """Check dcpy's config and connectors. Exits nonzero on any [✗]."""
    sections = run(Options(network=network, products=products, versions=versions))
    typer.echo(doctor.render(sections, verbose=verbose))
    raise typer.Exit(doctor.exit_code(sections))
