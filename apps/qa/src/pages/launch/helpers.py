"""The launch page's logic, kept out of streamlit: form fields from a request model's JSON schema,
the request from what was entered, and which field a run's product or template comes from."""

import json
import re
import unicodedata
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory

from dcpy.lifecycle.launch import choices
from dcpy.lifecycle.launch.models import REQUESTS
from dcpy.lifecycle.launch.runs import RunStatus

JOBS = list(REQUESTS)
# The jobs acting on a published version's datasets.
DISTRIBUTION_JOBS = ("package_datasets", "distribute")

# Jobs whose version is picked from the product's grid (choices.product_grid_versions), when
# it has one. Ingest's comes from its template's grid.
GRID_JOBS = ("build", "collect")
# Jobs whose version, when entered, is checked against the template's or product's scheme.
CHECKED_VERSION_JOBS = ("ingest", "build", "collect")
TYPED_VERSION_HELP = " Pick one, or type another (a patch, e.g. 26v2.1.1)."

# The field naming what a run is for, per job: its runs are tagged with it (dcpy's launch helper),
# so it's also what recent runs are listed by.
SUBJECT_FIELD = {job: "template" if job == "ingest" else "product" for job in JOBS}


def status_text(status: RunStatus, step: str | None = None) -> str:
    """A run's status in words, with its current step while it runs: `running · package`."""
    return f"{status} · {step}" if status == RunStatus.running and step else str(status)


# A promote's description names the draft revision (e.g. 2-fixes), so it's sent as a slug.
SUMMARY_MAX = 50  # PromoteRequest.summary's max_length

# How many of a product's builds the promote page lists, newest first.
PROMOTE_BUILDS_SHOWN = 10
# How many of a product's builds a build's `from_build` offers, newest first.
FROM_BUILDS_SHOWN = 20

# Fields only shown when they have choices: a template's preprocessing mode, when it has any.
HIDDEN_WITHOUT_CHOICES = {("ingest", "mode")}

# Request fields this page asks for as their opposite: (job, field) -> the checkbox shown instead.
# An ingest launched from here archives unless it's a dry run, as the stack's and DCP's ingest
# launchers do; the request (and the CLI) keep `push`, which is `not dry_run`.
INVERTED = {
    ("ingest", "push"): (
        "dry_run",
        "Dry run",
        "Extract and process the source, but archive nothing. Also skips the version-scheme "
        "and already-archived checks, which only run when archiving.",
    ),
}


# How words of a field name read in a label; any other word is lowercase.
LABEL_WORDS = {
    "csv": "CSV",
    "gdb": "GDB",
    "id": "ID",
    "ids": "IDs",
    "json": "JSON",
    "num": "number",
    "sql": "SQL",
    "url": "URL",
    "urls": "URLs",
}


def label(name: str) -> str:
    """A field's label from its name, in sentence case: output_csv -> Output CSV,
    destination_ids -> Destination IDs. Every form label goes through here."""
    words = [LABEL_WORDS.get(w, w) for w in name.lower().split("_") if w]
    if not words:
        return name
    return " ".join([words[0][:1].upper() + words[0][1:], *words[1:]])


@dataclass(frozen=True)
class FormField:
    name: str
    kind: str  # text, int, bool, list, choice, multichoice
    label: str
    help: str
    required: bool
    default: object
    disabled: bool = False
    options: tuple[str, ...] = ()
    # For a field shown as its opposite (INVERTED): the request field it sets, to `not value`.
    inverts: str | None = None


def _type(prop: dict) -> tuple[str, bool]:
    """(JSON type, nullable) of a schema property."""
    if "anyOf" in prop:
        types = [t.get("type") for t in prop["anyOf"]]
        nullable = "null" in types
        return next(t for t in types if t != "null"), nullable
    return prop.get("type", "string"), False


def _options(job: str, name: str, subject: str | None) -> list[str] | None:
    """Choices for a field, from dcpy; None when the field is free text. `subject` is the
    product picked (the template, for ingest)."""
    if name == "template":
        return choices.ingest_templates()
    if job == "ingest":
        if name == "mode" and subject:
            return choices.template_modes(subject)
        return None
    if name == "product":
        # Package and distribute also take products built elsewhere (product metadata only);
        # collect only products we don't build; the rest act on builds and drafts, so only
        # products with a folder under products/.
        if job == "collect":
            return choices.collected_products()
        return (
            choices.products()
            if job in DISTRIBUTION_JOBS
            else choices.product_folders()
        )
    product = subject
    if not product:
        return None
    if name == "recipe_file":
        return choices.recipe_files(product)
    if job == "build" and name == "from_build":
        return latest_builds(product, FROM_BUILDS_SHOWN)
    if job == "distribute" and name == "destination_ids":
        return choices.destinations(product)
    if job in DISTRIBUTION_JOBS and name == "datasets":
        return choices.datasets(product)
    if job == "package_datasets" and name == "source":
        return choices.destinations(product)
    if job == "distribute" and name == "destination_tags":
        return choices.destination_tags(product)
    if job == "distribute" and name == "destination_types":
        return choices.destination_types(product)
    return None


def form_fields(
    job: str,
    subject: str | None = None,
    options: Callable[[str, str, str | None], list[str] | None] = _options,
) -> list[FormField]:
    """The job's request as form fields, in the model's order. `subject` (the product, or the
    ingest template, once picked) fills the dropdowns that depend on it."""
    schema = REQUESTS[job].model_json_schema()
    required = set(schema.get("required", []))
    fields = []
    for name, prop in schema["properties"].items():
        json_type, _ = _type(prop)
        if json_type == "object":
            continue  # e.g. a build's config: not a single control
        if (job, name) in INVERTED:
            shown, shown_label, help = INVERTED[(job, name)]
            fields.append(
                FormField(
                    name=shown,
                    kind="bool",
                    label=shown_label,
                    help=help,
                    required=False,
                    default=False,
                    inverts=name,
                )
            )
            continue
        default = prop.get("default")
        opts = options(job, name, subject)
        if (job, name) in HIDDEN_WITHOUT_CHOICES and not opts:
            continue
        if json_type == "boolean":
            kind = "bool"
        elif json_type == "integer":
            kind = "int"
        elif json_type == "array":
            kind = "multichoice" if opts is not None else "list"
        else:
            kind = "choice" if opts is not None else "text"
        fields.append(
            FormField(
                name=name,
                kind=kind,
                label=label(name),
                help=prop.get("description", ""),
                required=name in required,
                default=default,
                disabled=bool(prop.get("readOnly")),
                options=tuple(opts or ()),
            )
        )
    return fields


def from_build_fields(fields: list[FormField], from_build: str) -> list[FormField]:
    """A build's fields once `from_build` is picked: the version is that build's (the request
    fills it in), so it's shown, not asked for."""
    from dcpy.lifecycle.stores.models import parse_build_id

    _, version = parse_build_id(from_build)
    return [
        replace(
            f,
            kind="text",
            default=version,
            disabled=True,
            help=f"The version of build {from_build}, which this build is from.",
        )
        if f.name == "version"
        else f
        for f in fields
    ]


def request_values(fields: list[FormField], entered: dict) -> dict:
    """The request's fields from what was entered: blanks dropped (the model's default then
    applies), ints parsed, comma-separated lists split, disabled fields left out, inverted
    checkboxes (dry run) turned back into the request's field (push)."""
    out: dict = {}
    for f in fields:
        if f.disabled:
            continue
        value = entered.get(f.name)
        if f.inverts:
            out[f.inverts] = not value
            continue
        if isinstance(value, str):
            value = value.strip()
        if value in (None, "", []):
            continue
        if f.kind == "int":
            value = int(value)
        elif f.kind == "list" and isinstance(value, str):
            value = [v.strip() for v in value.split(",") if v.strip()]
        out[f.name] = value
    return out


def subject(job: str, values: dict) -> tuple[str, str] | None:
    """(tag key, value) the job's runs for these values are tagged with."""
    key = SUBJECT_FIELD[job]
    return (key, values[key]) if values.get(key) else None


def latest_builds(product: str, n: int) -> list[str]:
    """A product's n latest build ids, newest first: what promote can take."""
    from dcpy.lifecycle.builds.artifacts import builds

    return builds.list_builds(product)[:n]


def slugify(text: str, max_length: int = SUMMARY_MAX) -> str:
    """A draft revision description as a slug: accents dropped (é -> e), lowercase, each run of
    anything but a-z and 0-9 one dash, no dash at either end, at most max_length characters.
    "Fixes: bad BBLs!" -> "fixes-bad-bbls". Empty when nothing's left."""
    ascii_text = (
        unicodedata.normalize("NFKD", text).encode("ascii", "ignore").decode("ascii")
    )
    slug = re.sub(r"[^a-z0-9]+", "-", ascii_text.lower()).strip("-")
    return slug[:max_length].rstrip("-")


@dataclass(frozen=True)
class BuildSummary:
    """One of a product's builds as the promote page lists it, from its build_metadata.json."""

    build_id: str
    version: str | None = None
    built_at: datetime | None = None
    commit: str | None = None
    run_url: str | None = None
    # The build's config (a recipe's `config:` keys, resolved), when its recipe declares any.
    resolved_config: dict | None = None
    # Keys whose value isn't the recipe's default: key -> (value, default). Promote warns.
    non_default_config: dict = field(default_factory=dict)
    error: str | None = None  # couldn't read or understand its metadata
    # Drafts (`version/revision`) promoted from it. A build is promoted at most once.
    drafts: list[str] = field(default_factory=list)


def _read_metadata(conn, product: str, version: str) -> dict:
    """A store version's build_metadata.json, as written: no model, so older and newer
    metadata both read."""
    with TemporaryDirectory() as tmp:
        result = conn.pull_versioned(
            key=product,
            version=version,
            filepath="build_metadata.json",
            destination_path=Path(tmp),
        )
        return json.loads(Path(result["path"]).read_text())


def read_build_metadata(product: str, build_id: str) -> dict:
    from dcpy.lifecycle.builds.connector import get_builds_default_connector

    return _read_metadata(get_builds_default_connector(), product, build_id)


def read_draft_metadata(product: str, version: str, revision: str) -> dict:
    from dcpy.lifecycle.builds.connector import get_drafts_default_connector

    return _read_metadata(
        get_drafts_default_connector(), product, f"{version}.{revision}"
    )


def read_published_metadata(product: str, version: str) -> dict:
    from dcpy.lifecycle.builds.connector import get_published_default_connector

    return _read_metadata(get_published_default_connector(), product, version)


def revision_num(revision: str) -> int:
    """A draft revision label's number: `2-fixes` -> 2."""
    head = revision.split("-", 1)[0]
    return int(head) if head.isdigit() else 0


def list_drafts(product: str) -> list[tuple[str, str]]:
    """A product's draft revisions as (version, revision), newest first: latest version, then
    highest revision number."""
    from dcpy.lifecycle.builds.connector import get_drafts_default_connector

    try:
        names = get_drafts_default_connector().list_versions(product)
    except AssertionError:  # the legacy drafts connector asserts there's at least one
        return []
    drafts = [tuple(n.rsplit(".", 1)) for n in names if "." in n]
    return sorted(
        ((v, r) for v, r in drafts),
        key=lambda d: (d[0], revision_num(d[1])),
        reverse=True,
    )


def list_published(product: str) -> list[str]:
    from dcpy.lifecycle.builds.connector import get_published_default_connector

    return [
        v
        for v in get_published_default_connector().list_versions(product)
        if v != "latest"
    ]


def promoted_builds(product: str, versions: set[str]) -> dict[str, list[str]]:
    """Build id -> the drafts (`version/revision`) promoted from it, for drafts of `versions`
    whose metadata records their build (promotes before that record nothing: unknown)."""
    out: dict[str, list[str]] = {}
    for version, revision in list_drafts(product):
        if version not in versions:
            continue
        try:
            build_id = read_draft_metadata(product, version, revision).get("build_id")
        except Exception:
            continue
        if build_id:
            out.setdefault(build_id, []).append(f"{version}/{revision}")
    return out


def _non_default_config(recipe: dict, resolved: dict) -> dict:
    from dcpy.lifecycle.builds import recipe_config
    from dcpy.lifecycle.builds.models import ConfigDeclaration

    declarations = {
        k: ConfigDeclaration.model_validate(v)
        for k, v in (recipe.get("config") or {}).items()
    }
    return {
        k: (v, declarations[k].default if k in declarations else None)
        for k, v in recipe_config.non_defaults(declarations, resolved).items()
    }


def summarize_build(build_id: str, metadata: dict) -> BuildSummary:
    """What promote shows of a build. The version and time fall back to the build id,
    `{timestamp}-{version}`, when the metadata lacks them."""
    stamp, _, id_version = build_id.partition("-")
    built_at = None
    for raw, fmt in [(metadata.get("timestamp"), None), (stamp, "%Y%m%dT%H%M")]:
        if not raw:
            continue
        try:
            built_at = (
                datetime.strptime(raw, fmt) if fmt else datetime.fromisoformat(raw)
            )
            break
        except (TypeError, ValueError):
            continue
    recipe = metadata.get("recipe") or {}
    resolved = recipe.get("resolved_config")
    non_default: dict = {}
    error = None
    if resolved:
        try:
            non_default = _non_default_config(recipe, resolved)
        except Exception as e:  # a config this code can't read: show it, don't judge it
            error = f"Couldn't compare its config with the recipe's defaults: {e}"
    return BuildSummary(
        build_id=build_id,
        version=metadata.get("version") or recipe.get("version") or id_version or None,
        built_at=built_at,
        commit=metadata.get("commit"),
        run_url=metadata.get("run_url"),
        resolved_config=resolved,
        non_default_config=non_default,
        error=error,
    )


def build_summaries(product: str, n: int) -> list[BuildSummary]:
    """A product's n latest builds, newest first, each with what its metadata says and the
    drafts it was promoted to (from the drafts store)."""
    out = []
    for build_id in latest_builds(product, n):
        try:
            out.append(
                summarize_build(build_id, read_build_metadata(product, build_id))
            )
        except Exception as e:
            out.append(
                replace(
                    summarize_build(build_id, {}),
                    error=f"No readable build metadata: {e}",
                )
            )
    try:
        promoted = promoted_builds(product, {b.version for b in out if b.version})
    except Exception:  # the drafts store can't say: every build stays promotable
        promoted = {}
    return [replace(b, drafts=promoted.get(b.build_id, [])) for b in out]


@dataclass(frozen=True)
class DraftSummary:
    """One draft revision as the publish page lists it."""

    version: str
    revision: str
    build_id: str | None = None
    built_at: datetime | None = None
    commit: str | None = None
    # The QA approval (approvals connector): approver, time, link. None: not approved.
    approval: dict | None = None
    # Published versions made from this draft (a patch is another one).
    published_as: list[str] = field(default_factory=list)
    error: str | None = None

    @property
    def revision_num(self) -> int:
        return revision_num(self.revision)


def draft_approvals(product: str) -> dict[tuple[str, str], dict]:
    """(version, revision) -> its approval (the earliest), from the approvals connector."""
    from dcpy.lifecycle import approvals

    out: dict[tuple[str, str], dict] = {}
    for a in sorted(approvals.source().approvals(product), key=lambda a: a.time):
        if a.product == product:
            out.setdefault(
                (a.version, a.revision),
                {"approver": a.approver, "time": a.time, "link": a.link},
            )
    return out


def _is_base_or_patch(published: str, version: str) -> bool:
    return published == version or published.startswith(f"{version}.")


def published_drafts(
    product: str, versions: set[str]
) -> dict[tuple[str, str], list[str]]:
    """(version, revision) -> the published versions made from it, for published versions of
    `versions` (and their patches). A published version names its draft in its metadata: the
    approval's draft when it has one, else its draft_revision_name."""
    out: dict[tuple[str, str], list[str]] = {}
    for published in list_published(product):
        base = next((v for v in versions if _is_base_or_patch(published, v)), None)
        if base is None:
            continue
        md = read_published_metadata(product, published)
        approval = md.get("approval") or {}
        draft = (
            (approval["version"], approval["revision"])
            if approval.get("version") and approval.get("revision")
            else (base, md.get("draft_revision_name"))
        )
        if draft[1]:
            out.setdefault(draft, []).append(published)
    return out


def draft_summaries(product: str, n: int) -> list[DraftSummary]:
    """A product's n latest draft revisions, newest first, each with its build, its approval
    and whether it's been published."""
    drafts = list_drafts(product)[:n]
    versions = {v for v, _ in drafts}
    errors = []
    try:
        approved = draft_approvals(product)
    except Exception as e:
        approved = {}
        errors.append(f"Couldn't read approvals: {e}")
    try:
        published = published_drafts(product, versions)
    except Exception as e:
        published = {}
        errors.append(f"Couldn't tell what's published: {e}")
    out = []
    for version, revision in drafts:
        summary = DraftSummary(
            version=version,
            revision=revision,
            approval=approved.get((version, revision)),
            published_as=published.get((version, revision), []),
            error="; ".join(errors) or None,
        )
        try:
            md = read_draft_metadata(product, version, revision)
        except Exception as e:
            out.append(replace(summary, error=f"No readable draft metadata: {e}"))
            continue
        built = summarize_build(md.get("build_id") or "", md)
        out.append(
            replace(
                summary,
                build_id=md.get("build_id"),
                built_at=built.built_at,
                commit=md.get("commit"),
            )
        )
    return out


def declared_config(product: str, recipe_file: str) -> dict:
    """The build config a product's recipe declares (its base recipe's merged in), as plain
    dicts ({type, default, description, options}) by key. {} for a recipe without config."""
    from dcpy.configuration import PRODUCTS_DIR
    from dcpy.lifecycle.builds import plan

    path = PRODUCTS_DIR / product / f"{recipe_file}.yml"
    if not path.is_file():
        return {}
    declared = plan.declared_config(path) or {}
    return {k: d.model_dump(mode="json") for k, d in declared.items()}


def _same_value(a, b) -> bool:
    return type(a) is type(b) and a == b


def config_overrides(declared: dict, values: dict) -> dict:
    """The values that differ from their declared default, in declaration order: what a build
    request's config carries."""
    return {
        k: values[k]
        for k, d in declared.items()
        if k in values and not _same_value(values[k], d["default"])
    }


def config_summary(overrides: dict) -> str:
    """One line on a build's config: `All defaults`, `2 flags on: a, b`, or for other values
    `2 non-default: a, n=3`."""
    if not overrides:
        return "All defaults"
    n = len(overrides)
    if all(v is True for v in overrides.values()):
        return f"{n} flag{'s' if n > 1 else ''} on: {', '.join(overrides)}"
    shown = [k if v is True else f"{k}={v!r}" for k, v in overrides.items()]
    return f"{n} non-default: {', '.join(shown)}"
