"""`dcpy doctor`: one health report for this process's config, made of sections.

Config and Connectors come from dcpy-connectors' generic report. Other packages add theirs with
`register_section`, called at import of a module the CLI imports."""

import importlib.metadata
from collections.abc import Callable
from dataclasses import dataclass

import typer

from dcpy.connectors import checks, doctor
from dcpy.connectors.doctor import Section
from dcpy.lifecycle import config, connectivity, versions
from dcpy.lifecycle.connector_registry import connectors
from dcpy.lifecycle.launch import choices


@dataclass(frozen=True)
class Options:
    network: bool = False


SectionFn = Callable[[Options], Section | None]  # None: nothing to report

_sections: list[SectionFn] = []


def register_section(fn: SectionFn) -> SectionFn:
    """Add a section to the report, after those already registered. Usable as a decorator."""
    _sections.append(fn)
    return fn


register_section(lambda _: doctor.config_section())
register_section(lambda _: doctor.connectors_section(connectors))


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
    return section


register_section(lambda _: stores_section())


def version_schemes_section() -> Section:
    """The schemes version strings are parsed with, in the order they're tried, and the
    DCPY_CONFIG file each came from."""
    section = Section("Version schemes")
    try:
        registered = versions.schemes()
    except Exception as e:
        section.fail(f"{type(e).__name__}: {e}")
        return section
    for i, scheme in enumerate(registered, 1):
        origin = (
            doctor._display_path(scheme.source)
            if scheme.source
            else f"lifecycle default: no {versions.VERSION_SCHEMES_SECTION}: in DCPY_CONFIG"
        )
        section.info(f"{i}. {scheme.path} ({origin})")
    section.summary = ", ".join(s.scheme.__name__ for s in registered)
    return section


register_section(lambda _: version_schemes_section())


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
        "build products": choices.build_products,
        "publishing products": choices.publishing_products,
        "metadata products": choices.metadata_products,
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
):
    """Check dcpy's config and connectors. Exits nonzero on any [✗]."""
    sections = run(Options(network=network))
    typer.echo(doctor.render(sections, verbose=verbose))
    raise typer.Exit(doctor.exit_code(sections))
