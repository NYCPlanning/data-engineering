"""Which setup functions have configured this process: the code that registers connectors,
version schemes and ingest groups (lifecycle's own registries are empty, or hold generic
defaults, until one runs).

A house package (DCP's is dcpy-gde) runs its setup through `run`, which records it for
`dcpy doctor` and makes it idempotent, then `run_extra` for the one overlay hook,
DCPY_SETUP_EXTRA=module.path:function (e.g. a local stack's extra connectors).

Processes that don't call a setup themselves get one from the environment: on first use of a
registry, if no setup has run, `ensure` runs DCPY_SETUP=module.path:function, then
DCPY_SETUP_EXTRA."""

import importlib
import os
import threading
from collections.abc import Callable

SETUP_ENV_VAR = "DCPY_SETUP"
SETUP_EXTRA_ENV_VAR = "DCPY_SETUP_EXTRA"

# Where DCP's registrations live, for messages when nothing's configured. A hint, never an
# import: lifecycle doesn't depend on dcpy-gde.
HINT = (
    f"Set {SETUP_ENV_VAR}=dcpy.gde:setup, or run `python -m dcpy.gde ...` (or `dcpy ...`): "
    "DCP's are registered by dcpy.gde.setup()."
)

_ran: dict[str, Callable[[], None]] = {}
_via: dict[str, str] = {}  # setup name: the env var that triggered it
_ensured = False
_lock = threading.RLock()


class SetupError(Exception):
    pass


def run(name: str, fn: Callable[[], None]) -> bool:
    """Call `fn` once per process under `name`; later calls do nothing. True if it ran now."""
    with _lock:
        if name in _ran:
            return False
        # recorded first: a registry `fn` touches calls `ensure`, which must see a setup running
        _ran[name] = fn
        try:
            fn()
        except Exception:
            del _ran[name]
            raise
        return True


def ran() -> list[str]:
    """The setups that ran, in order."""
    return list(_ran)


def describe() -> list[str]:
    """The setups that ran, in order, each with how it was triggered when that was the
    environment (`dcpy.gde via DCPY_SETUP`)."""
    return [f"{name} via {_via[name]}" if name in _via else name for name in _ran]


def rerun() -> None:
    """Call every setup that ran again, in order (after the registries were cleared)."""
    for fn in list(_ran.values()):
        fn()


def _load(path: str, env_var: str) -> Callable[[], None]:
    module_name, _, attr = path.partition(":")
    if not (module_name and attr):
        raise SetupError(
            f"{env_var} must look like 'module.path:function', got {path!r}"
        )
    try:
        fn = getattr(importlib.import_module(module_name), attr)
    except (ImportError, AttributeError) as e:
        raise SetupError(f"{env_var}={path}: can't load it: {e}") from e
    if not callable(fn):
        raise SetupError(f"{env_var}={path} isn't callable")
    return fn


def run_extra() -> bool:
    """Run the function DCPY_SETUP_EXTRA names, once. Unset: nothing. True if it ran now."""
    path = os.environ.get(SETUP_EXTRA_ENV_VAR, "").strip()
    if not path or path in _ran:
        return False
    return run(path, _load(path, SETUP_EXTRA_ENV_VAR))


def ensure() -> None:
    """Called on first use of a registry: if no setup has run, run DCPY_SETUP's function, then
    DCPY_SETUP_EXTRA's. Once per process; unset, nothing. A setup that ran already (say,
    `python -m dcpy.gde`'s) isn't run again."""
    global _ensured
    if _ensured:
        return
    with _lock:
        if _ensured:
            return
        _ensured = (
            True  # first, so registrations made by the setup don't come back here
        )
        path = os.environ.get(SETUP_ENV_VAR, "").strip()
        if _ran or not path:
            return
        try:
            fn = _load(path, SETUP_ENV_VAR)
            before = set(_ran)
            fn()
        except Exception:
            _ensured = (
                False  # so the next use raises again, rather than running unconfigured
            )
            raise
        added = [n for n in _ran if n not in before]
        if not added:  # a function that doesn't record itself through `run`
            _ran[path] = fn
            added = [path]
        extra = os.environ.get(SETUP_EXTRA_ENV_VAR, "").strip()
        for name in added:
            if name != extra:
                _via[name] = SETUP_ENV_VAR
        run_extra()


def _reset() -> None:
    """Forget every setup (tests)."""
    global _ensured
    with _lock:
        _ran.clear()
        _via.clear()
        _ensured = False
