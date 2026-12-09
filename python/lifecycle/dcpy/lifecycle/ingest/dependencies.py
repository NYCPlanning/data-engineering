"""Dependencies between ingest templates (`depends_on`).

A template that depends on other datasets is ingested once per version of its parents: its
source reads a parent (`source: {type: edm.recipes.datasets, key: <parent>}`) at the version it's
ingested at. Ingest reads it from the store it archives to (DCPY_INGEST_DATASETS_CONNECTOR),
whatever connector the source names. So a child's versions are its parents' versions, in their
scheme:

- a child's source must be an edm.recipes.datasets read of one of its parents;
- every parent of a child must have the same version scheme (declared, or inherited from its
  own parents), and a child that declares a scheme must declare that one;
- a child is ready at a version when every parent has that version archived;
- datasets linked by dependencies share one grid of versions, named by their family's root.

`load` reads every template and never raises over a bad one: a template with an unknown parent,
a source other than a parent, in a cycle, with mixed schemes, or below such a template, is left out of the graph and its reason
is in `errors`. `check` raises with every reason, for CI.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping
from dataclasses import dataclass, field, replace
from pathlib import Path

from pydantic import ValidationError

from dcpy.lifecycle import connectivity, dataset_versions
from dcpy.lifecycle.ingest.models import Source

DEPENDS_ON_FIELD = "depends_on"
# The source type a child reads its parent through.
PARENT_SOURCE_TYPE = "edm.recipes.datasets"


@dataclass(frozen=True)
class Template:
    id: str
    datasets: tuple[str, ...]  # the datasets it archives
    depends_on: tuple[
        str, ...
    ] = ()  # parent dataset ids (or template ids: all its datasets)
    version_scheme: str | None = None  # as declared
    source_type: str | None = None
    source_key: str | None = None


class DependencyError(ValueError):
    pass


@dataclass
class IngestDependencies:
    templates: dict[str, Template]
    # {template id: why its dependencies can't be used}. Those templates have no parents,
    # children or family here.
    errors: dict[str, str] = field(default_factory=dict)
    # Templates with valid dependencies, parents before children. Excludes templates in `errors`.
    order: list[str] = field(default_factory=list)
    _schemes: dict[str, str | None] = field(default_factory=dict)  # by dataset
    _families: dict[str, str] = field(default_factory=dict)  # dataset: family root

    def template_of(self, dataset: str) -> str | None:
        for t in self.templates.values():
            if dataset in t.datasets:
                return t.id
        return None

    def is_valid(self, template: str) -> bool:
        return template in self.templates and template not in self.errors

    def parents(self, template: str) -> list[str]:
        """The datasets `template` depends on, when its dependencies are valid."""
        if not self.is_valid(template):
            return []
        return list(self.templates[template].depends_on)

    def children(self, dataset: str) -> list[str]:
        """Templates with valid dependencies that depend on `dataset`, parents first."""
        return [t for t in self.order if dataset in self.templates[t].depends_on]

    def dependents(self) -> list[str]:
        """Every template with valid dependencies on another, parents first."""
        return [t for t in self.order if self.templates[t].depends_on]

    def scheme(self, dataset: str) -> str | None:
        """`dataset`'s version scheme: declared, or its parents'."""
        return self._schemes.get(dataset)

    def family(self, dataset: str) -> str:
        """The dataset whose grid of versions `dataset` shares: the first root (by id) of the
        datasets linked to it by valid dependencies, or itself."""
        return self._families.get(dataset, dataset)

    def is_ready(
        self, template: str, version: str, archived: Mapping[str, Collection[str]]
    ) -> bool:
        """Whether every parent of `template` has `version`, given {dataset: archived
        versions}. False for a template without valid dependencies."""
        parents = self.parents(template)
        return bool(parents) and all(version in archived.get(p, ()) for p in parents)


def _read_templates(template_dir: Path) -> dict[str, Template]:
    templates = {}
    for path in sorted(template_dir.glob("*.yml")):
        raw = dataset_versions._read_template(path)
        parents = raw.get(DEPENDS_ON_FIELD) or []
        source = _source(raw)
        templates[path.stem] = Template(
            id=path.stem,
            datasets=tuple(dataset_versions.template_dataset_ids(raw)),
            depends_on=tuple(parents) if isinstance(parents, list) else (),
            version_scheme=raw.get(dataset_versions.VERSION_SCHEME_FIELD),
            source_type=source.type if source else None,
            source_key=source.key if source else None,
        )
    return templates


def depends_on(template_path: Path) -> list[str]:
    """The template's `depends_on`, as written."""
    found = dataset_versions._read_template(template_path).get(DEPENDS_ON_FIELD)
    return list(found) if isinstance(found, list) else []


def _source(raw: dict) -> Source | None:
    """A template's source: `ingestion.source`, or `source` for a multi-dataset template."""
    found = raw.get("source") or (raw.get("ingestion") or {}).get("source")
    try:
        return Source.model_validate(found)
    except ValidationError:
        return None


def _cycles(edges: Mapping[str, Collection[str]]) -> set[str]:
    """Nodes on a cycle of {node: the nodes it points to} (Tarjan)."""
    index: dict[str, int] = {}
    low: dict[str, int] = {}
    stack: list[str] = []
    on_stack: set[str] = set()
    cyclic: set[str] = set()

    def visit(v: str) -> None:
        index[v] = low[v] = len(index)
        stack.append(v)
        on_stack.add(v)
        for w in edges.get(v, ()):
            if w not in index:
                visit(w)
                low[v] = min(low[v], low[w])
            elif w in on_stack:
                low[v] = min(low[v], index[w])
        if low[v] == index[v]:
            component = []
            while True:
                w = stack.pop()
                on_stack.discard(w)
                component.append(w)
                if w == v:
                    break
            if len(component) > 1 or v in edges.get(v, ()):
                cyclic.update(component)

    for v in sorted(edges):
        if v not in index:
            visit(v)
    return cyclic


def build(templates: Mapping[str, Template]) -> IngestDependencies:
    """The dependency graph of `templates`, with the reasons any can't be used."""
    archived_by = {ds: t.id for t in templates.values() for ds in t.datasets}
    errors: dict[str, str] = {}

    def expand(parent: str) -> tuple[str, ...]:
        """A parent is a dataset, or a template: all its datasets."""
        if parent in archived_by or parent not in templates:
            return (parent,)
        return templates[parent].datasets

    templates = {
        id: replace(
            t,
            depends_on=tuple(
                dict.fromkeys(ds for p in t.depends_on for ds in expand(p))
            ),
        )
        for id, t in templates.items()
    }

    parent_templates: dict[str, list[str]] = {}
    for t in templates.values():
        unknown = [p for p in t.depends_on if p not in archived_by]
        if unknown:
            errors[t.id] = (
                f"depends_on {', '.join(unknown)}, which no ingest template archives"
            )
        elif t.depends_on and (
            t.source_type != PARENT_SOURCE_TYPE or t.source_key not in t.depends_on
        ):
            errors[t.id] = (
                f"its source must be a {PARENT_SOURCE_TYPE} read of one of its parents "
                f"({', '.join(t.depends_on)}), not {t.source_type} {t.source_key}"
            )
        parent_templates[t.id] = sorted(
            {archived_by[p] for p in t.depends_on if p in archived_by}
        )

    cyclic = _cycles(parent_templates)
    for name in sorted(cyclic):
        errors.setdefault(name, "its depends_on is part of a cycle")

    # Parents before children (Kahn's), leaving out cycles.
    remaining = {
        t: {p for p in ps if p not in cyclic}
        for t, ps in parent_templates.items()
        if t not in cyclic
    }
    order: list[str] = []
    ready = sorted(t for t, ps in remaining.items() if not ps)
    while ready:
        name = ready.pop(0)
        order.append(name)
        for child, ps in sorted(remaining.items()):
            if name in ps:
                ps.discard(name)
                if not ps:
                    ready.append(child)
        ready.sort()

    schemes: dict[str, str | None] = {}
    for t_id in order:
        t = templates[t_id]
        if t_id in errors:
            continue
        bad_parents = [p for p in parent_templates[t_id] if p in errors]
        if bad_parents:
            errors[t_id] = (
                f"depends on {', '.join(bad_parents)}, whose dependencies are invalid"
            )
            continue
        if not t.depends_on:
            for ds in t.datasets:
                schemes[ds] = t.version_scheme
            continue
        parent_schemes = {p: schemes.get(p) for p in t.depends_on}
        distinct = set(parent_schemes.values())
        if len(distinct) > 1:
            errors[t_id] = "its parents' version schemes differ: " + ", ".join(
                f"{p} {s or 'undeclared'}" for p, s in sorted(parent_schemes.items())
            )
            continue
        (inherited,) = distinct
        if t.version_scheme and t.version_scheme != inherited:
            errors[t_id] = (
                f"declares version_scheme {t.version_scheme}, but its parents' is "
                f"{inherited or 'undeclared'}: a child's versions are its parents'"
            )
            continue
        for ds in t.datasets:
            schemes[ds] = inherited

    valid_order = [t for t in order if t not in errors]

    # Families: union the datasets of each valid child with its parents.
    union: dict[str, str] = {}

    def find(x: str) -> str:
        while union.get(x, x) != x:
            x = union[x]
        return x

    for t_id in valid_order:
        t = templates[t_id]
        for ds in t.datasets:
            for p in t.depends_on:
                a, b = find(ds), find(p)
                if a != b:
                    union[a] = b
    roots_by_family: dict[str, list[str]] = {}
    linked = set(union) | set(union.values())
    for ds in linked:
        if not templates[archived_by[ds]].depends_on:
            roots_by_family.setdefault(find(ds), []).append(ds)
    families = {ds: min(roots_by_family[find(ds)]) for ds in linked}

    return IngestDependencies(
        templates=templates,
        errors=errors,
        order=valid_order,
        _schemes=schemes,
        _families=families,
    )


def load(template_dir: Path | None = None) -> IngestDependencies:
    """The dependency graph of every ingest template in `template_dir` (TEMPLATE_DIR)."""
    return build(_read_templates(template_dir or connectivity.template_directory()))


def check(template_dir: Path | None = None) -> IngestDependencies:
    """`load`, raising DependencyError with every invalid template's reason."""
    deps = load(template_dir)
    if deps.errors:
        raise DependencyError(
            "Invalid ingest template dependencies:\n"
            + "\n".join(f"- {t}: {why}" for t, why in sorted(deps.errors.items()))
        )
    return deps
