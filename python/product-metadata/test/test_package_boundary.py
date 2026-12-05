import pytest


def test_cannot_import_lifecycle():
    """dcpy-lifecycle sits near the top of the dependency hierarchy - nothing below it should
    import from it. Only meaningful when run against an isolated sync (uv sync --package
    dcpy-product-metadata), the only context where dcpy.lifecycle is absent - see
    bash/run_isolated_tests.sh.
    """
    with pytest.raises(ImportError):
        import dcpy.lifecycle  # noqa: F401
