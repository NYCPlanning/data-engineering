"""`dcpy doctor`: one health report for this process's config, made of sections.

Config and Connectors come from dcpy-connectors' generic report. Other packages add theirs with
`register_section`, called at import of a module the CLI imports."""

from collections.abc import Callable
from dataclasses import dataclass

import typer

from dcpy.connectors import doctor
from dcpy.connectors.doctor import Section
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
