from __future__ import annotations

import importlib
import os
import re
import threading
from abc import ABC, abstractmethod
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any, Callable, ClassVar, Generic, TypeVar, overload

import yaml
from pydantic import BaseModel, PrivateAttr, ValidationError, field_validator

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


### Connector config (DCPY_CONFIG)
DCPY_CONFIG_ENV_VAR = "DCPY_CONFIG"
_CONFIG_SECTIONS = {"connectors"}


class ConnectorConfigError(Exception):
    pass


def register_config_section(name: str):
    """Claim a top-level `name:` section of DCPY_CONFIG files, for the package that owns it to
    read with `read_config_section`. The loader ignores sections nobody claimed; `dcpy doctor`
    warns about them."""
    _CONFIG_SECTIONS.add(name)


def import_object(path: str) -> Any:
    """The object at `module.path:Attr` (or `module.path:Class.attr`)."""
    module_name, _, attr_path = path.partition(":")
    if not (module_name and attr_path):
        raise ConnectorConfigError(
            f"Expected an import path like 'module.path:Name', got {path!r}"
        )
    try:
        obj: Any = importlib.import_module(module_name)
        for attr in attr_path.split("."):
            obj = getattr(obj, attr)
    except (ImportError, AttributeError) as e:
        raise ConnectorConfigError(f"Can't load {path!r}: {e}") from e
    return obj


class ConnectorSpec(BaseModel, extra="forbid"):
    """One entry under `connectors:`. `factory` is `module.path:Callable`, e.g.
    `dcpy.connectors.web:WebConnector` or `dcpy.lifecycle.stores.connectors:DraftsConnector.create`.
    It's imported, and called with `kwargs`, when the connector is first looked up."""

    factory: str
    kwargs: dict[str, Any] = {}
    _source: Path | None = PrivateAttr(default=None)

    @property
    def source(self) -> Path | None:
        """The config file this entry came from."""
        return self._source

    @field_validator("factory")
    @classmethod
    def _module_and_callable(cls, factory: str) -> str:
        module, _, attr = factory.partition(":")
        if not (module and attr):
            raise ValueError(
                f"factory must look like 'module.path:Callable', got {factory!r}"
            )
        return factory

    def resolve_factory(self) -> Callable[..., Any]:
        obj = import_object(self.factory)
        if not callable(obj):
            raise ConnectorConfigError(f"Factory {self.factory!r} isn't callable")
        return obj

    def build(self, env: Mapping[str, str] | None = None) -> Any:
        """Import the factory and call it with the kwargs, env vars filled in."""
        kwargs = interpolate(self.kwargs, os.environ if env is None else env)
        return self.resolve_factory()(**kwargs)


def _closing_brace(text: str, start: int) -> int:
    """Index of the `}` closing the `${` that ends just before `start`."""
    depth = 1
    i = start
    while i < len(text):
        if text.startswith("${", i):
            depth += 1
            i += 2
            continue
        if text[i] == "}":
            depth -= 1
            if depth == 0:
                return i
        i += 1
    raise ConnectorConfigError(f"Unclosed '${{' in {text!r}")


_VAR_EXPR = re.compile(r"([A-Za-z_][A-Za-z0-9_]*)(?:(:?-)(.*))?", re.DOTALL)


def _interpolate_str(text: str, env: Mapping[str, str]) -> str:
    out = []
    i = 0
    while (start := text.find("${", i)) != -1:
        out.append(text[i:start])
        end = _closing_brace(text, start + 2)
        expr = text[start + 2 : end]
        match = _VAR_EXPR.fullmatch(expr)
        if not match:
            raise ConnectorConfigError(f"Can't read '${{{expr}}}' in {text!r}")
        name, op, default = match.groups()
        value = env.get(name)
        if op is None:
            if value is None:
                raise ConnectorConfigError(f"Environment variable {name} isn't set")
            out.append(value)
        elif value is None or (op == ":-" and value == ""):
            out.append(_interpolate_str(default, env))
        else:
            out.append(value)
        i = end + 1
    out.append(text[i:])
    return "".join(out)


def interpolate(value: Any, env: Mapping[str, str]) -> Any:
    """Fill env vars into every string in `value` (dicts and lists are walked).

    `${VAR}` fails if VAR isn't set. `${VAR:-default}` uses the default when VAR is unset or
    empty, `${VAR-default}` only when it's unset. Defaults can hold `${...}` themselves."""
    if isinstance(value, str):
        return _interpolate_str(value, env)
    if isinstance(value, dict):
        return {k: interpolate(v, env) for k, v in value.items()}
    if isinstance(value, list):
        return [interpolate(v, env) for v in value]
    return value


def config_paths_from_env() -> list[Path]:
    """The files in DCPY_CONFIG, ':'-separated, in order. Unset or empty: none."""
    value = os.environ.get(DCPY_CONFIG_ENV_VAR, "")
    return [Path(p) for p in value.split(":") if p.strip()]


def _read_config_file(path: Path) -> dict:
    """A DCPY_CONFIG file's top level."""
    try:
        data = yaml.safe_load(path.read_text()) or {}
    except (OSError, yaml.YAMLError) as e:
        raise ConnectorConfigError(
            f"Can't read {path} (from {DCPY_CONFIG_ENV_VAR}): {e}"
        ) from e
    if not isinstance(data, dict):
        raise ConnectorConfigError(f"{path}: expected a mapping at the top level")
    return data


def unclaimed_config_sections(path: Path | str) -> list[str]:
    """Top-level keys of a DCPY_CONFIG file that no package registered (likely a typo, or the
    package that reads it isn't imported). Keys starting with `x-` are a place for YAML anchors,
    never a section."""
    data = _read_config_file(Path(path))
    return sorted(
        str(k)
        for k in data
        if not str(k).startswith("x-") and k not in _CONFIG_SECTIONS
    )


def read_config_section(
    paths: Sequence[Path | str], section: str
) -> list[tuple[Path, Any]]:
    """`section` of each file that has one, in order, with the file it came from."""
    found = []
    for path in map(Path, paths):
        data = _read_config_file(path)
        if section in data:
            found.append((path, data[section]))
    return found


def load_connector_specs(paths: Sequence[Path | str]) -> dict[str, ConnectorSpec]:
    """The `connectors:` of each file, merged in order: a later file's entry replaces an earlier
    one of the same name."""
    specs: dict[str, ConnectorSpec] = {}
    for path, entries in read_config_section(paths, "connectors"):
        for name, entry in (entries or {}).items():
            try:
                specs[name] = ConnectorSpec.model_validate(entry)
                specs[name]._source = path
            except ValidationError as e:
                raise ConnectorConfigError(f"{path}: connector {name!r}: {e}") from e
    return specs


class ConnectorRegistry(Generic[_C]):
    """A Registry for Connectors, looked up by name.

    Connectors are registered directly (`register`), or from config files
    (`from_config`, DCPY_CONFIG by default). A config registry reads its files on first use, and
    builds each connector on its first lookup, so a connector missing a secret only fails when
    it's used."""

    MISSING_CONN_ERROR_PREFIX = "No registered connector named:"

    _connectors: dict[str, _C]
    _factories: dict[str, Callable[[], _C]]

    def __init__(self, connectors: dict[str, _C] | None = None):
        self._connectors = dict(connectors or {})
        self._factories = {}
        self._specs: dict[str, ConnectorSpec] = {}
        self._config_paths: Sequence[Path | str] | None = None
        self._pending_load = False
        self._lock = threading.RLock()

    @classmethod
    def from_config(
        cls, paths: Sequence[Path | str] | None = None
    ) -> ConnectorRegistry[_C]:
        """A registry of the connectors in `paths` (default: the files in DCPY_CONFIG, read at
        first use). Nothing is read or built here."""
        registry = cls()
        registry._config_paths = paths
        registry._pending_load = True
        return registry

    def reload(self):
        """Drop every connector, including ones registered by hand, and read the config files
        again on next use."""
        with self._lock:
            self._connectors = {}
            self._factories = {}
            self._specs = {}
            self._pending_load = True

    def _ensure_loaded(self):
        if not self._pending_load:
            return
        with self._lock:
            if not self._pending_load:
                return
            self._pending_load = False
            paths = (
                config_paths_from_env()
                if self._config_paths is None
                else self._config_paths
            )
            for name, spec in load_connector_specs(paths).items():
                self._register_spec(name, spec)
            logger.debug(f"Connectors from {paths}: {self.list_registered()}")

    def _register_spec(self, name: str, spec: ConnectorSpec):
        def build() -> _C:
            try:
                conn = spec.build()
            except Exception as e:
                e.add_note(f"Building connector {name!r} with {spec.factory}")
                raise
            if not isinstance(conn, GenericConnector):
                raise ConnectorConfigError(
                    f"Connector {name!r}: {spec.factory} returned a {type(conn).__name__}, not a connector"
                )
            return conn  # type: ignore[return-value]

        self.register_factory(build, conn_type=name)
        self._specs[name] = spec

    def config_spec(self, conn_type: str) -> ConnectorSpec | None:
        """The config entry `conn_type` was registered from, if it came from a config file."""
        self._ensure_loaded()
        return self._specs.get(conn_type)

    def register(self, connector: _C, *, conn_type: str = ""):
        self._ensure_loaded()
        conn_type = conn_type or connector.conn_type
        logger.debug(f"registering {conn_type}")
        with self._lock:
            self._factories.pop(conn_type, None)
            self._specs.pop(conn_type, None)
            self._connectors[conn_type] = connector

    def register_factory(self, factory: Callable[[], _C], *, conn_type: str):
        """Register a connector that's built by `factory` on its first lookup."""
        self._ensure_loaded()
        with self._lock:
            self._connectors.pop(conn_type, None)
            self._specs.pop(conn_type, None)
            self._factories[conn_type] = factory

    def clear(self):
        """Empty the registry. A config registry won't read its files again until `reload`."""
        with self._lock:
            self._pending_load = False
            self._connectors = {}
            self._factories = {}
            self._specs = {}

    def list_registered(self) -> list[str]:
        self._ensure_loaded()
        return [*self._connectors, *self._factories]

    def _missing(self, item) -> Exception:
        config = os.environ.get(DCPY_CONFIG_ENV_VAR) or "unset"
        return Exception(
            f"{self.MISSING_CONN_ERROR_PREFIX} {item}. Registered connectors: "
            f"{self.list_registered()}. Connectors are configured by the files in "
            f"{DCPY_CONFIG_ENV_VAR} (currently: {config})."
        )

    def _get(self, conn_type: str) -> _C:
        self._ensure_loaded()
        if conn_type in self._connectors:
            return self._connectors[conn_type]
        with self._lock:
            if conn_type in self._connectors:
                return self._connectors[conn_type]
            if conn_type not in self._factories:
                raise self._missing(conn_type)
            conn = self._factories[conn_type]()
            del self._factories[conn_type]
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
        self._ensure_loaded()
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
                sub._factories[name] = lambda name=name: self._get(name)  # type: ignore[assignment, misc]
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
