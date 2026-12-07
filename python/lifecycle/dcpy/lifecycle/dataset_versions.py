"""A dataset's versions in a store, sorted by `versions.eligibility`: the ones `latest` and
`freshest` choose from, and the ones they skip.

An ingest template may name the scheme its versions are in (`version_scheme: school_year`).
Then only that scheme's versions are eligible, for every dataset the template archives."""

from __future__ import annotations

import functools
from pathlib import Path

import jinja2
import yaml

from dcpy.connectors import ingest_datastore
from dcpy.lifecycle import connectivity, versions

VERSION_SCHEME_FIELD = "version_scheme"


def _read_template(path: Path) -> dict:
    env = jinja2.Environment(undefined=jinja2.ChainableUndefined)
    return yaml.safe_load(env.from_string(path.read_text()).render()) or {}


def template_dataset_ids(template: dict) -> list[str]:
    """The datasets a template archives: its own id, or each of its `datasets:`."""
    if "datasets" in template:
        return [d["id"] for d in template["datasets"] if "id" in d]
    return [template["id"]] if "id" in template else []


def read_declared_schemes(template_dir: Path) -> dict[str, str]:
    """{dataset id: version_scheme} for every dataset whose ingest template declares one, read
    now (declared_schemes caches it)."""
    declared: dict[str, str] = {}
    if not template_dir.is_dir():
        return declared
    for path in sorted(template_dir.glob("*.yml")):
        text = path.read_text()
        if VERSION_SCHEME_FIELD not in text:
            continue
        template = _read_template(path)
        if scheme := template.get(VERSION_SCHEME_FIELD):
            for ds in template_dataset_ids(template):
                declared[ds] = scheme
    return declared


_declared_schemes = functools.cache(read_declared_schemes)


def declared_schemes(template_dir: Path | None = None) -> dict[str, str]:
    """{dataset id: version_scheme} for every dataset whose ingest template declares one.
    Read once per template directory."""
    return dict(
        _declared_schemes((template_dir or connectivity.template_directory()).resolve())
    )


def declared_scheme(dataset_id: str, template_dir: Path | None = None) -> str | None:
    return declared_schemes(template_dir).get(dataset_id)


def eligibility(
    connector, key: str, *, source: str = "", template_dir: Path | None = None
) -> versions.Eligibility:
    """`key`'s versions in `connector`, sorted into eligible and skipped. In an ingest
    datastore, the template's declared scheme applies, and archive times are read (one per
    version) only when the versions are in several schemes. Elsewhere (e.g. published
    products) there are neither."""
    is_ingest = isinstance(connector, ingest_datastore.Connector)
    return versions.eligibility(
        connector.list_versions(key),
        key=f"{key} in {source}" if source else key,
        archived=(lambda: connector.get_archive_dates(key)) if is_ingest else None,
        scheme=declared_scheme(key, template_dir) if is_ingest else None,
    )


def freshest(
    connector, key: str, *, source: str = "", template_dir: Path | None = None
) -> str:
    """The highest eligible version of `key` in `connector` (versions.freshest)."""
    e = eligibility(connector, key, source=source, template_dir=template_dir)
    e.log_skipped("Freshest version")
    return e.freshest


def latest(
    connector: ingest_datastore.Connector,
    key: str,
    *,
    template_dir: Path | None = None,
) -> str:
    """The most recently archived eligible version of `key` (versions.latest)."""
    return versions.latest(
        connector.get_archive_dates(key),
        key=key,
        scheme=declared_scheme(key, template_dir),
    )
