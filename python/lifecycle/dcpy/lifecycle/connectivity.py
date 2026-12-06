"""Which external hosts our ingest templates and distribution destinations reach, and whether
each is reachable from here: DNS, TCP, then one HTTPS request, so a failure says at which stage
(a DNS failure, a blocked TCP port and an HTTP 403 call for different fixes)."""

from __future__ import annotations

import functools
from dataclasses import dataclass, field
from pathlib import Path

import jinja2
import yaml

from dcpy import configuration
from dcpy.connectors import checks
from dcpy.connectors.esri.models import services_url
from dcpy.connectors.registry import ConnectorRegistry
from dcpy.connectors.socrata.configuration import server_url
from dcpy.lifecycle.connector_registry import connectors as default_registry
from dcpy.utils.logging import logger

# Source types whose `key` is the URL itself.
URL_SOURCE_TYPES = {"file_download", "api"}


@dataclass
class SourceHost:
    host: str
    port: int
    url: str  # what the check requests
    templates: list[str] = field(default_factory=list)
    destinations: list[str] = field(default_factory=list)

    @property
    def used_by(self) -> list[str]:
        return [*self.templates, *self.destinations]


def template_directory() -> Path:
    """TEMPLATE_DIR, or the repo's ingest_templates/ next to product-metadata/ (so it's found
    from any working directory, e.g. apps/qa)."""
    configured = Path(configuration.INGEST_DEF_DIR)
    if configured.is_dir():
        return configured
    return configuration.PRODUCT_METADATA_REPO_PATH.parent / "ingest_templates"


def _read_templated_yaml(path: Path) -> dict:
    """A template's YAML with Jinja variables ({{ version }}) rendered empty: hosts never
    depend on them."""
    env = jinja2.Environment(undefined=jinja2.ChainableUndefined)
    return yaml.safe_load(env.from_string(path.read_text()).render()) or {}


def _connector_urls(registry: ConnectorRegistry, conn_type: str) -> tuple[str, ...]:
    if conn_type not in registry:
        return ()
    try:
        return registry[conn_type].check_urls()
    except Exception as e:
        logger.debug(f"Connector {conn_type!r} failed to build: {e}")
        return ()


def source_urls(source: dict, registry: ConnectorRegistry) -> list[str]:
    """The URLs a template's `ingestion.source` reaches. None for storage (s3, edm.*): those
    are our own buckets, checked through their connectors."""
    source_type = source.get("type", "")
    if source_type in URL_SOURCE_TYPES:
        url = source.get("url") or source.get("endpoint") or source.get("key")
        return [checks.root_url(url)] if url and "://" in url else []
    if source_type == "socrata":
        return [f"https://{server_url(source['org'])}/"]
    if source_type == "arcgis_feature_server":
        return [f"{services_url(source['server'])}?f=json"]
    return list(_connector_urls(registry, source_type))


def source_hosts(
    *,
    template_dir: Path | None = None,
    metadata_dir: Path | None = None,
    registry: ConnectorRegistry | None = None,
) -> list[SourceHost]:
    """Every distinct host our ingest templates and product-metadata destinations reach, with
    which templates (by id) and destinations (`product/dataset:destination`) use it. A
    destination's host is its connector's (e.g. open_data: data.cityofnewyork.us)."""
    registry = default_registry if registry is None else registry
    template_dir = template_dir or template_directory()
    metadata_dir = metadata_dir or configuration.PRODUCT_METADATA_REPO_PATH
    hosts: dict[tuple[str, int], SourceHost] = {}

    def add(url: str, *, template: str = "", destination: str = ""):
        host, port = checks.host_port(url)
        entry = hosts.setdefault((host, port), SourceHost(host, port, url))
        if template and template not in entry.templates:
            entry.templates.append(template)
        if destination and destination not in entry.destinations:
            entry.destinations.append(destination)

    for path in sorted(template_dir.glob("*.yml")):
        try:
            source = _read_templated_yaml(path).get("ingestion", {}).get("source", {})
            urls = source_urls(source, registry)
        except Exception as e:
            logger.warning(f"Can't read the source of {path.name}: {e}")
            continue
        for url in urls:
            add(url, template=path.stem)

    for path in sorted((metadata_dir / "products").glob("*/*/metadata.yml")):
        try:
            destinations = _read_templated_yaml(path).get("destinations") or []
        except Exception as e:
            logger.warning(f"Can't read {path}: {e}")
            continue
        dataset = f"{path.parent.parent.name}/{path.parent.name}"
        for destination in destinations:
            for url in _connector_urls(registry, destination.get("type", "")):
                add(url, destination=f"{dataset}:{destination.get('id')}")

    return sorted(hosts.values(), key=lambda h: (h.host, h.port))


def check_source_hosts(
    hosts: list[SourceHost], *, timeout: float = checks.DEFAULT_TIMEOUT_SECONDS
) -> list[tuple[SourceHost, checks.CheckResult]]:
    """`checks.check_url` on each host, concurrently."""
    results = checks.run_concurrently(
        {
            i: functools.partial(checks.check_url, h.url, timeout)
            for i, h in enumerate(hosts)
        },
        timeout=timeout,
    )
    return [(h, results[i]) for i, h in enumerate(hosts)]
