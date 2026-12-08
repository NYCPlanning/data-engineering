"""Which setup functions have configured this process: the code that registers connectors,
version schemes and ingest groups (lifecycle's own registries are empty, or hold generic
defaults, until one runs).

A house package (DCP's is dcpy-gde) runs its setup through `run`, which records it for
`dcpy doctor` and makes it idempotent, then `run_extra` for the one overlay hook,
DCPY_SETUP_EXTRA=module.path:function (e.g. a local stack's extra connectors)."""

import importlib
import os
from collections.abc import Callable

SETUP_EXTRA_ENV_VAR = "DCPY_SETUP_EXTRA"

# Where DCP's registrations live, for messages when nothing's configured. A hint, never an
# import: lifecycle doesn't depend on dcpy-gde.
HINT = "DCP's are registered by dcpy.gde.setup(); run `python -m dcpy.gde ...` (or `dcpy ...`)."

_ran: dict[str, Callable[[], None]] = {}


class SetupError(Exception):
    pass


def run(name: str, fn: Callable[[], None]) -> bool:
    """Call `fn` once per process under `name`; later calls do nothing. True if it ran now."""
    if name in _ran:
        return False
    fn()
    _ran[name] = fn
    return True


def ran() -> list[str]:
    """The setups that ran, in order."""
    return list(_ran)


def rerun() -> None:
    """Call every setup that ran again, in order (after the registries were cleared)."""
    for fn in list(_ran.values()):
        fn()


def _load(path: str) -> Callable[[], None]:
    module_name, _, attr = path.partition(":")
    if not (module_name and attr):
        raise SetupError(
            f"{SETUP_EXTRA_ENV_VAR} must look like 'module.path:function', got {path!r}"
        )
    try:
        fn = getattr(importlib.import_module(module_name), attr)
    except (ImportError, AttributeError) as e:
        raise SetupError(f"{SETUP_EXTRA_ENV_VAR}={path}: can't load it: {e}") from e
    if not callable(fn):
        raise SetupError(f"{SETUP_EXTRA_ENV_VAR}={path} isn't callable")
    return fn


def run_extra() -> bool:
    """Run the function DCPY_SETUP_EXTRA names, once. Unset: nothing. True if it ran now."""
    path = os.environ.get(SETUP_EXTRA_ENV_VAR, "").strip()
    if not path or path in _ran:
        return False
    return run(path, _load(path))
