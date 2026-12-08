import sys
import types

import pytest

from dcpy.lifecycle import setup


@pytest.fixture(autouse=True)
def no_setups(monkeypatch):
    monkeypatch.setattr(setup, "_ran", {})
    monkeypatch.setattr(setup, "_via", {})
    monkeypatch.setattr(setup, "_ensured", False)
    monkeypatch.delenv(setup.SETUP_ENV_VAR, raising=False)
    monkeypatch.delenv(setup.SETUP_EXTRA_ENV_VAR, raising=False)


@pytest.fixture
def module(monkeypatch):
    """A module `name` in sys.modules whose `setup` appends to the returned list."""

    def make(name: str, record: bool = False):
        calls: list[str] = []
        mod = types.ModuleType(name)

        def fn():
            calls.append(name)
            if record:  # a house package's setup records itself
                setup.run(f"{name}.house", lambda: None)

        mod.setup = fn  # type: ignore[attr-defined]
        monkeypatch.setitem(sys.modules, name, mod)
        return calls

    return make


def test_run_is_idempotent_and_recorded():
    calls = []
    assert setup.run("house", lambda: calls.append("house"))
    assert not setup.run("house", lambda: calls.append("again"))
    assert calls == ["house"]
    assert setup.ran() == ["house"]

    setup.rerun()
    assert calls == ["house", "house"]


def test_a_failing_setup_isnt_recorded():
    def broken():
        raise RuntimeError("no")

    with pytest.raises(RuntimeError):
        setup.run("broken", broken)
    assert setup.ran() == []


def test_run_extra(monkeypatch):
    calls = []
    module = types.ModuleType("my_overlay")
    module.setup = lambda: calls.append("overlay")  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "my_overlay", module)

    assert not setup.run_extra()  # unset: nothing
    monkeypatch.setenv(setup.SETUP_EXTRA_ENV_VAR, "my_overlay:setup")
    assert setup.run_extra()
    assert not setup.run_extra()
    assert calls == ["overlay"]
    assert setup.ran() == ["my_overlay:setup"]


@pytest.mark.parametrize(
    "value, match",
    [
        ("no_colon", "module.path:function"),
        ("dcpy.no_such_module:setup", "can't load it"),
        ("dcpy.lifecycle.setup:nope", "can't load it"),
        ("dcpy.lifecycle.setup:SETUP_EXTRA_ENV_VAR", "isn't callable"),
    ],
)
def test_bad_extra(monkeypatch, value, match):
    monkeypatch.setenv(setup.SETUP_EXTRA_ENV_VAR, value)
    with pytest.raises(setup.SetupError, match=match):
        setup.run_extra()


def test_ensure_runs_dcpy_setup_then_extra_once(monkeypatch, module):
    house, overlay = module("house_setup"), module("overlay_setup")
    monkeypatch.setenv(setup.SETUP_ENV_VAR, "house_setup:setup")
    monkeypatch.setenv(setup.SETUP_EXTRA_ENV_VAR, "overlay_setup:setup")
    setup.ensure()
    setup.ensure()
    assert house == ["house_setup"] and overlay == ["overlay_setup"]
    assert setup.describe() == [
        "house_setup:setup via DCPY_SETUP",
        "overlay_setup:setup",
    ]


def test_ensure_names_what_the_setup_recorded(monkeypatch, module):
    module("house_pkg", record=True)
    monkeypatch.setenv(setup.SETUP_ENV_VAR, "house_pkg:setup")
    setup.ensure()
    assert setup.describe() == ["house_pkg.house via DCPY_SETUP"]


def test_ensure_does_nothing_when_a_setup_ran(monkeypatch, module):
    house = module("house_setup")
    setup.run("cli", lambda: None)
    monkeypatch.setenv(setup.SETUP_ENV_VAR, "house_setup:setup")
    setup.ensure()
    assert house == [] and setup.ran() == ["cli"]


def test_ensure_unset_does_nothing():
    setup.ensure()
    assert setup.ran() == []


def test_ensure_bad_value_names_the_variable(monkeypatch):
    monkeypatch.setenv(setup.SETUP_ENV_VAR, "dcpy.no_such_module:setup")
    with pytest.raises(setup.SetupError, match="DCPY_SETUP=dcpy.no_such_module:setup"):
        setup.ensure()
    with pytest.raises(
        setup.SetupError
    ):  # still raises: never runs unconfigured quietly
        setup.ensure()


def test_registries_run_dcpy_setup_on_first_use(monkeypatch, module):
    from dcpy.connectors.registry import ConnectorRegistry
    from dcpy.connectors.web import WebConnector

    def register():
        registry.register_factory(WebConnector, conn_type="from_setup")

    mod = types.ModuleType("registering_setup")
    mod.setup = register  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "registering_setup", mod)
    monkeypatch.setenv(setup.SETUP_ENV_VAR, "registering_setup:setup")
    registry = ConnectorRegistry(on_use=setup.ensure)
    assert registry.list_registered() == ["from_setup"]
