import pytest


def test_cannot_import_lifecycle():
    """dcpy-lifecycle sits near the top of the dependency hierarchy (it depends on every
    other dcpy-* package but dcpy-services and dcpy-gde) - nothing below it should import
    from it. Only meaningful when run against an isolated sync (uv sync --package
    dcpy-connectors), the only context where dcpy.lifecycle is absent - see
    bash/run_isolated_tests.sh.
    """
    with pytest.raises(ImportError):
        import dcpy.lifecycle  # noqa: F401


def test_cannot_import_gde():
    """dcpy-gde (house code) configures a process through dcpy.gde.setup(); library packages
    never import it."""
    with pytest.raises(ImportError):
        import dcpy.gde  # noqa: F401
