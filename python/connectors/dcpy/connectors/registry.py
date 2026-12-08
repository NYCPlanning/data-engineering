from __future__ import annotations

import threading
from abc import ABC, abstractmethod
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, ClassVar, Generic, TypeVar, overload

from pydantic import BaseModel

from dcpy.connectors import checks
from dcpy.utils.logging import logger


### Connector Base Classes
class GenericConnector(ABC, BaseModel, extra="forbid"):
    conn_type: str

    # Fixed URLs this connector reaches, first one checked by `check()`. Also how connectivity
    # reports attribute a template or destination that names this connector to a host.
    CHECK_URLS: ClassVar[tuple[str, ...]] = ()

    def check_urls(self) -> tuple[str, ...]:
        """The URLs this connector reaches (CHECK_URLS, unless its config names its host)."""
        return self.CHECK_URLS

    def check(
        self, timeout: float = checks.DEFAULT_TIMEOUT_SECONDS
    ) -> checks.CheckResult:
        """A cheap, read-only call to see if this connector's backend is reachable. By default,
        one GET to the first of `check_urls()`; not implemented when there are none."""
        urls = self.check_urls()
        if not urls:
            return checks.CheckResult.not_implemented()
        return checks.check_url(urls[0], timeout)


class Push(GenericConnector, ABC):
    def push(self, key: str, **kwargs) -> Any:
        """Push to a destination."""


class VersionSearch(ABC):
    @abstractmethod
    def list_versions(self, key: str, *, sort_desc: bool = True, **kwargs) -> list[str]:
        pass

    @abstractmethod
    def get_latest_version(self, key: str, **kwargs) -> str:
        pass

    def version_exists(self, key: str, version: str, **kwargs) -> bool:
        return version in self.list_versions(key, **kwargs)


class Pull(GenericConnector, ABC):
    def get_latest_version(self, key: str, **kwargs) -> str | None:
        return None

    @abstractmethod
    def pull(self, key: str, destination_path: Path, **kwargs) -> dict:
        """Pull a dataset to the given path"""

    def get_pull_local_sub_path(self, key: str, **kwargs) -> Path:
        """Calculate where the file should be stored locally, e.g. /{key}/{version}/
        Different resources might organize their local resources differently, for example
        if the source for `data.csv` implements drafts per version, the local subpath might be
        /{key}/{version}/{draft}/data.csv
        """
        if "version" in kwargs:
            return (
                Path(key) / kwargs["version"]
            )  # This is maybe a bit more logic than we want here, but seems broadly applicable enough
        else:
            return Path(key)


class Connector(Push, Pull, ABC):
    """A connector that does not version datasets but only stores the "current" or "latest" versions"""


class VersionedConnector(Connector, VersionSearch, ABC):
    """A connector that implements the most standard connector behavior (pull, push, version)"""

    def pull(self, key: str, destination_path: Path, **kwargs) -> dict:
        """Pull a dataset to the given path"""
        return self.pull_versioned(key, destination_path=destination_path, **kwargs)

    def push(self, key: str, **kwargs) -> dict:
        return self.push_versioned(key, **kwargs)

    @abstractmethod
    def pull_versioned(
        self, key: str, version: str, destination_path: Path, **kwargs
    ) -> dict:
        """Pull a dataset to the given path"""

    @abstractmethod
    def push_versioned(self, key: str, version: str, **kwargs) -> dict:
        """Push to a destination that implements versioning."""

    @abstractmethod
    def get_latest_version(self, key: str, **kwargs) -> str:
        pass

    def resource_exists(
        self, key: str, version: str, resource_path: str, **kwargs
    ) -> bool:
        """Check if a resource exists within a versioned key.

        Args:
            key: The resource key (e.g., product name)
            version: The version
            resource_path: Path to resource within the version (e.g., "build_metadata.json")
                          Can be a file, directory, or empty string for version root
            **kwargs: Additional connector-specific arguments

        Returns:
            True if the resource exists, False otherwise

        Raises:
            NotImplementedError: If the connector does not implement this method
        """
        raise NotImplementedError(
            f"{self.__class__.__name__} must implement resource_exists() method. "
            "Default implementation removed to avoid accidentally downloading large files."
        )


# TODO - this doesn't really belong. If we moved from key/version to more of a path, this could be done away with
class StorageConnector(Connector, ABC):
    """A connector that does not version datasets but only stores the "current" or "latest" versions"""

    @abstractmethod
    def exists(self, key: str) -> bool:
        return False

    @abstractmethod
    def get_subfolders(self, prefix: str) -> list[str]:
        return []


_C = TypeVar("_C", bound=GenericConnector)
_C2 = TypeVar("_C2", bound=GenericConnector)


class ConnectorConfigError(Exception):
    pass


Kwargs = Mapping[str, Any]


@dataclass(frozen=True)
class Registration:
    """A connector registered by factory: built on its first lookup by calling `factory` with
    `kwargs` (a mapping, or a function returning one, called then, so it can read the
    environment at that point). `origin` says who registered it, for `dcpy doctor`."""

    factory: Callable[..., Any]
    kwargs: Kwargs | Callable[[], Kwargs] | None = None
    origin: str | None = None

    def resolved_kwargs(self) -> dict[str, Any]:
        kwargs = self.kwargs() if callable(self.kwargs) else self.kwargs
        return dict(kwargs or {})


class ConnectorRegistry(Generic[_C]):
    """A Registry for Connectors, looked up by name.

    Connectors are registered in code: an instance (`register`), or a factory that builds one on
    its first lookup (`register_factory`), so a connector missing a secret only fails when it's
    used. `hint` is added to the error for a name nobody registered. `on_use`, if given, is
    called before every access, register and lookup alike (e.g. to run a setup on first use)."""

    MISSING_CONN_ERROR_PREFIX = "No registered connector named:"

    _connectors: dict[str, _C]
    _factories: dict[str, Registration]

    def __init__(
        self,
        connectors: dict[str, _C] | None = None,
        *,
        hint: str = "",
        on_use: Callable[[], None] | None = None,
    ):
        self._connectors = dict(connectors or {})
        self._factories = {}
        self.hint = hint
        self._on_use = on_use
        self._lock = threading.RLock()

    def _used(self):
        if self._on_use is not None:
            self._on_use()

    def register(self, connector: _C, *, conn_type: str = ""):
        self._used()
        conn_type = conn_type or connector.conn_type
        logger.debug(f"registering {conn_type}")
        with self._lock:
            self._factories.pop(conn_type, None)
            self._connectors[conn_type] = connector

    def register_factory(
        self,
        factory: Callable[..., _C],
        *,
        conn_type: str,
        kwargs: Kwargs | Callable[[], Kwargs] | None = None,
        origin: str | None = None,
    ):
        """Register a connector that's built by `factory(**kwargs)` on its first lookup.
        Replaces anything registered under `conn_type`."""
        self._used()
        with self._lock:
            self._connectors.pop(conn_type, None)
            self._factories[conn_type] = Registration(factory, kwargs, origin)

    def registration(self, conn_type: str) -> Registration | None:
        """How `conn_type` was registered, if by factory (and not yet replaced)."""
        self._used()
        return self._factories.get(conn_type)

    def clear(self):
        """Empty the registry."""
        self._used()
        with self._lock:
            self._connectors = {}
            self._factories = {}

    def list_registered(self) -> list[str]:
        self._used()
        return list(dict.fromkeys([*self._connectors, *self._factories]))

    def _missing(self, item) -> Exception:
        return Exception(
            f"{self.MISSING_CONN_ERROR_PREFIX} {item}. Registered connectors: "
            f"{self.list_registered()}." + (f" {self.hint}" if self.hint else "")
        )

    def _build(self, conn_type: str, registration: Registration) -> _C:
        try:
            conn = registration.factory(**registration.resolved_kwargs())
        except Exception as e:
            e.add_note(f"Building connector {conn_type!r}")
            raise
        if not isinstance(conn, GenericConnector):
            raise ConnectorConfigError(
                f"Connector {conn_type!r}: its factory returned a {type(conn).__name__}, not a connector"
            )
        return conn  # type: ignore[return-value]

    def _get(self, conn_type: str) -> _C:
        self._used()
        if conn_type in self._connectors:
            return self._connectors[conn_type]
        with self._lock:
            if conn_type in self._connectors:
                return self._connectors[conn_type]
            if conn_type not in self._factories:
                raise self._missing(conn_type)
            conn = self._build(conn_type, self._factories[conn_type])
            # the registration stays, for `registration()`; the built connector is used
            self._connectors[conn_type] = conn
            return conn

    @overload
    def __getitem__(self, item: tuple[str, type[_C2]]) -> _C2: ...

    @overload
    def __getitem__(self, item: str) -> _C: ...

    def __getitem__(self, item: str | tuple[str, type[_C2]]) -> _C2 | _C:
        if isinstance(item, str):
            conn_type = item
            type_validator = None
        else:
            conn_type, type_validator = item

        c = self._get(conn_type)
        if type_validator:
            assert isinstance(c, type_validator), (
                f"expected {c} to be type {type_validator}. Found {type(c)}"
            )
        return c

    def __contains__(self, item):
        self._used()
        return item in self._connectors or item in self._factories

    def get_subregistry(
        self, cls: type[_C2] | Callable[[], _C2]
    ) -> ConnectorRegistry[_C2]:
        """The connectors that are instances of `cls`. Builds every connector to check its type;
        one that fails to build stays in, and raises its error when it's looked up."""
        # just declare that our cls is a type, and get on with our lives
        _cls: type[_C2] = cls  # type: ignore
        sub = ConnectorRegistry[_C2]()
        for name in self.list_registered():
            try:
                conn = self._get(name)
            except Exception as e:
                logger.debug(f"Connector {name!r} failed to build: {e}")
                sub._factories[name] = Registration(lambda name=name: self._get(name))
                continue
            if isinstance(conn, _cls):
                sub._connectors[name] = conn
        return sub

    @property
    def versioned(self) -> ConnectorRegistry[VersionedConnector]:
        return self.get_subregistry(VersionedConnector)

    @property
    def pull(self) -> ConnectorRegistry[Pull]:
        return self.get_subregistry(Pull)

    @property
    def push(self) -> ConnectorRegistry[Push]:
        return self.get_subregistry(Push)
