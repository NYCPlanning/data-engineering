import importlib.metadata

import pytest


def test_imports():
    """dcpy-gde is the top of the house: it imports, factories and all."""
    from dcpy.gde.config import factories  # noqa: F401


@pytest.mark.parametrize(
    "package", ["dcpy-lifecycle", "dcpy-connectors", "dcpy-utils", "dcpy-services"]
)
def test_nothing_below_depends_on_gde(package):
    """Library packages never depend on dcpy-gde; it plugs in through DCPY_CONFIG."""
    try:
        requires = importlib.metadata.requires(package) or []
    except importlib.metadata.PackageNotFoundError:
        pytest.skip(f"{package} isn't installed in this sync")
    assert not [r for r in requires if r.startswith("dcpy-gde")]
