import sys
import types

import pytest

from dcpy.lifecycle import setup


@pytest.fixture(autouse=True)
def no_setups(monkeypatch):
    monkeypatch.setattr(setup, "_ran", {})
    monkeypatch.delenv(setup.SETUP_EXTRA_ENV_VAR, raising=False)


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
