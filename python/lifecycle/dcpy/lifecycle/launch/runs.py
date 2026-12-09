"""Runs of launch requests, and the backend that starts and tracks them.

Lifecycle defines what a run is (`Run`, with a `RunStatus` of its own) and what a backend does
(`RunBackend`), but not which orchestrator runs the jobs: a house package registers a backend
with `register_backend` in its setup (DCP's: dcpy.gde.setup()), and launchers get it from
`get_backend`. Registering a factory, not a backend, keeps setup free of network calls and of
the backend's configuration until something launches.
"""

import threading
from collections.abc import Callable
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Protocol

from dcpy.lifecycle import setup


class LaunchError(Exception):
    pass


class RunStatus(StrEnum):
    queued = "queued"
    running = "running"
    succeeded = "succeeded"
    failed = "failed"
    canceled = "canceled"


ACTIVE_STATUSES = frozenset({RunStatus.queued, RunStatus.running})


@dataclass(frozen=True)
class Run:
    run_id: str
    job: str
    status: RunStatus
    url: str
    tags: dict[str, str] = field(default_factory=dict)
    # The step a running run is on, or the last one to finish; None before any starts.
    current_step: str | None = None
    created: float | None = None  # epoch seconds
    ended: float | None = None
    # True when a launch found this identical run in flight instead of starting one.
    existing: bool = False

    @property
    def active(self) -> bool:
        """Queued or running: not finished, and not on its way out."""
        return self.status in ACTIVE_STATUSES


class RunBackend(Protocol):
    """Starts and tracks runs. Requests arrive validated (dcpy.lifecycle.launch.requests);
    the backend needn't know their models."""

    def launch(self, job: str, request: dict, tags: dict[str, str]) -> Run:
        """Start a run of `job` for the request (its JSON), tagged with `tags`."""
        ...

    def active_run(self, job: str, tags: dict[str, str]) -> Run | None:
        """The newest queued or running run of `job` carrying every tag in `tags`."""
        ...

    def runs(
        self,
        tags: dict[str, str] | None = None,
        job: str | None = None,
        limit: int = 20,
    ) -> list[Run]:
        """Runs carrying every tag in `tags` (and of `job`), newest first, each with its
        current step: one call for a table of runs."""
        ...

    def run(self, run_id: str) -> Run:
        """One run. LaunchError if the backend doesn't know it."""
        ...

    def wait(self, run_id: str, timeout: float = 3600, poll: float = 5) -> Run:
        """The run once it's finished, or as last seen when `timeout` seconds pass."""
        ...


_factory: Callable[[], RunBackend] | None = None
_origin: str | None = None
_lock = threading.Lock()


def register_backend(
    factory: Callable[[], RunBackend], origin: str | None = None
) -> None:
    """Make `factory` the run backend. It's called by each `get_backend`, so it should be
    cheap and make no network calls."""
    global _factory, _origin
    with _lock:
        _factory, _origin = factory, origin


def clear_backend() -> None:
    global _factory, _origin
    with _lock:
        _factory, _origin = None, None


def backend_origin() -> str | None:
    """Who registered the backend (for messages), if they said."""
    return _origin


def get_backend() -> RunBackend:
    """The registered run backend. LaunchError when none is registered."""
    setup.ensure()
    factory = _factory
    if factory is None:
        raise LaunchError(f"No run backend is registered. {setup.HINT}")
    return factory()
