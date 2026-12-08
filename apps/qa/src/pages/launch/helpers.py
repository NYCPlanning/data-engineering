"""The launch page's logic, kept out of streamlit: form fields from a request model's JSON schema,
the request from what was entered, and which field a run's product or template comes from."""

import re
import unicodedata
from collections.abc import Callable
from dataclasses import dataclass

from dcpy.lifecycle.launch import choices
from dcpy.lifecycle.launch.models import REQUESTS

JOBS = list(REQUESTS)

# The field naming what a run is for, per job: its runs are tagged with it (dcpy's launch helper),
# so it's also what recent runs are listed by.
SUBJECT_FIELD = {job: "template" if job == "ingest" else "product" for job in JOBS}

# A promote's description names the draft revision (e.g. 2-fixes), so it's sent as a slug.
SUMMARY_MAX = 50  # PromoteRequest.summary's max_length

# How many of a product's builds the promote page lists, newest first.
PROMOTE_BUILDS_SHOWN = 10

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
        # Distribute also takes products built elsewhere (product metadata only); the rest
        # act on builds and drafts, so only products with a folder under products/.
        return choices.products() if job == "distribute" else choices.product_folders()
    product = subject
    if not product:
        return None
    if name == "recipe_file":
        return choices.recipe_files(product)
    if job == "distribute" and name == "destination_ids":
        return choices.destinations(product)
    if job == "distribute" and name == "datasets":
        return choices.datasets(product)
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
