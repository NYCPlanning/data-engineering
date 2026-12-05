"""`dcpy doctor`: one health report for this process's config, made of sections.

Config and Connectors come from dcpy-connectors' generic report. Other packages add theirs with
`register_section`, called at import of a module the CLI imports."""

import importlib.metadata
from collections.abc import Callable
from dataclasses import dataclass

import typer

from dcpy.connectors import doctor
from dcpy.connectors.doctor import Section
from dcpy.lifecycle import config, versions
from dcpy.lifecycle.connector_registry import connectors


@dataclass(frozen=True)
class Options:
    network: bool = False


SectionFn = Callable[[Options], Section]

_sections: list[SectionFn] = []


def register_section(fn: SectionFn) -> SectionFn:
    """Add a section to the report, after those already registered. Usable as a decorator."""
    _sections.append(fn)
    return fn


register_section(lambda _: doctor.config_section())
register_section(
    lambda options: doctor.connectors_section(connectors, network=options.network)
)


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


def run(options: Options) -> list[Section]:
    sections = []
    for fn in _sections:
        try:
            sections.append(fn(options))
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
        help="One cheap call per storage connector to check it's reachable",
    ),
):
    """Check dcpy's config and connectors. Exits nonzero on any [✗]."""
    sections = run(Options(network=network))
    typer.echo(doctor.render(sections, verbose=verbose))
    raise typer.Exit(doctor.exit_code(sections))
