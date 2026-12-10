import pytest


def test_cannot_import_services():
    """dcpy-services sits above dcpy-lifecycle (it depends on lifecycle, like the apps do),
    so lifecycle must never import from it. Only meaningful when run against an isolated
    sync (uv sync --package dcpy-lifecycle), the only context where dcpy.services is
    genuinely absent - see bash/run_isolated_tests.sh.
    """
    with pytest.raises(ImportError):
        import dcpy.services  # noqa: F401


def test_cannot_import_gde():
    """dcpy-gde (the house package) sits above dcpy-lifecycle; lifecycle reaches DCP's config
    only through what dcpy.gde.setup() registers, never by import. Only meaningful in an
    isolated sync."""
    with pytest.raises(ImportError):
        import dcpy.gde  # noqa: F401


def test_lifecycle_doesnt_name_an_orchestrator():
    """Lifecycle defines what a run backend does (dcpy.lifecycle.launch.runs); which one runs
    the jobs is the house package's choice (dcpy.gde.setup() registers DCP's). So nothing
    under dcpy/lifecycle names one: not a module, an identifier, a docstring or an env var."""
    from pathlib import Path

    root = Path(__file__).resolve().parent.parent / "dcpy"
    named = [
        f"{path.relative_to(root)}:{n}"
        for path in sorted(root.rglob("*"))
        if path.is_file() and path.suffix in {".py", ".sql", ".yml", ".yaml", ".md"}
        for n, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1)
        if "dagster" in line.lower()
    ]
    assert not named, named
    assert not [
        p
        for p in root.rglob("*")
        if "dagster" in p.name.lower() and "__pycache__" not in p.parts
    ]
