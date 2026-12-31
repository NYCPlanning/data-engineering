"""Approvals: who approved a product's draft for publishing, when, and where it's recorded.

An approval names one draft revision (`<product>/<version>/draft/<revision>/`). Where approvals
come from is a connector, an `ApprovalSource`, registered like any other and looked up by name:
`DCPY_APPROVALS_CONNECTOR`, by default `approvals`. Publishing records the approval of the draft
it publishes in the published version's build metadata.

Promoting a build asks the same source for a review of the new draft (`request_review`), so
reviewers find it where they approve it. A source that takes no requests ignores it. A request
that fails raises: promote checks first (`check_review_requests`), so a source missing its
configuration fails before anything is promoted.

An approved draft of a version not yet published publishes as that version. One of a version
already published publishes as its next patch when it's newer than every draft that version
and its patches were published from, and not from a build one of them was (`to_publish`).

    dcpy lifecycle approvals list template
    dcpy lifecycle approvals approve template 24Q3 1 --approver me
"""

from abc import ABC, abstractmethod
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime

import typer
from pydantic import BaseModel

from dcpy.connectors.registry import GenericConnector
from dcpy.lifecycle import config
from dcpy.utils.logging import logger


class Approval(BaseModel, extra="forbid"):
    product: str
    version: str
    # The draft revision's label, e.g. `1` or `2-fixes`. None on an approval that wasn't a
    # draft's: an upload published with no draft, before products made elsewhere were built.
    revision: str | None = None
    approver: str
    time: datetime
    link: str | None = None

    @property
    def revision_num(self) -> int:
        from dcpy.lifecycle import versions

        assert self.revision, (
            f"{self.product} {self.version}'s approval isn't a draft's"
        )
        return versions.parse_draft_version(self.revision).revision_num

    @property
    def draft(self) -> str:
        """`<version>/<revision>`."""
        return f"{self.version}/{self.revision}"


class ReviewRequest(BaseModel, extra="forbid"):
    """A new draft revision, for review."""

    product: str
    version: str
    revision: str
    location: str  # where the draft is, e.g. its folder in the drafts store
    build_id: str | None = None  # the build promoted to it
    link: str | None = None  # the run that promoted it

    @property
    def draft(self) -> str:
        """`<version>/<revision>`."""
        return f"{self.version}/{self.revision}"


class ApprovalSource(GenericConnector, ABC):
    """Where approvals of drafts are recorded."""

    @abstractmethod
    def approvals(self, product: str | None = None) -> list[Approval]:
        """Every approval of a draft of `product`, or of every product's."""

    def approve(
        self, product: str, version: str, revision: str, approver: str
    ) -> Approval:
        """Record an approval. Not every source takes one."""
        raise NotImplementedError(f"{type(self).__name__} doesn't take approvals")

    def check_review_requests(self) -> None:
        """Raise if `request_review` can't work as configured (e.g. a missing token), so a
        promote fails before it copies anything. By default, nothing to check."""

    def request_review(self, request: ReviewRequest) -> str | None:
        """Ask for a review of a new draft revision, where it's approved. Returns where the
        request is (a link), or None when nothing was requested. Asking again for the same
        revision returns the first request rather than making another. Not every source
        takes requests: by default, nothing is requested."""
        logger.info(
            f"{type(self).__name__} takes no review requests: none made for "
            f"{request.product} {request.draft}"
        )
        return None


def source_name() -> str:
    return config.connector_name("builds", "default_approvals_connector")


def source() -> ApprovalSource:
    from dcpy.lifecycle.connector_registry import connectors

    name = source_name()
    conn = connectors[name]
    if not isinstance(conn, ApprovalSource):
        raise TypeError(
            f"Connector {name!r} is a {type(conn).__name__}, not an ApprovalSource"
        )
    return conn


def check_review_requests() -> None:
    """Raise if the approvals source can't take review requests as configured."""
    source().check_review_requests()


def request_review(request: ReviewRequest) -> str | None:
    """Ask the approvals source for a review of a new draft revision."""
    return source().request_review(request)


def approval_for(product: str, version: str, revision: str) -> Approval | None:
    """The approval of one draft revision, the earliest if there are several."""
    found = [
        a
        for a in source().approvals(product)
        if a.product == product and a.version == version and a.revision == revision
    ]
    return min(found, key=lambda a: a.time) if found else None


@dataclass(frozen=True)
class PublishedFrom:
    """The draft a published version came from, as its build_metadata.json records it."""

    version: str
    revision: str | None  # the draft revision's label; None when it isn't recorded
    build_id: str | None


@dataclass(frozen=True)
class ToPublish:
    """What an approval publishes: `version` (the draft's own, or its next patch), or nothing
    (None), and why."""

    version: str | None
    is_patch: bool
    reason: str


def _revision_num(label: str) -> int:
    from dcpy.lifecycle import versions

    return versions.parse_draft_version(label).revision_num


def to_publish(
    approval: Approval,
    published_versions: list[str],
    published_from: Callable[[str], PublishedFrom],
    draft_build_id: Callable[[], str | None],
) -> ToPublish:
    """What an approved draft revision R of version V publishes as, given the product's
    published versions:

    - V isn't published: V.
    - R, or the build R was promoted from, is already published as V or one of its patches:
      nothing. So an approval publishes at most once.
    - R is older than the newest draft revision V or a patch of it was published from:
      nothing.
    - None of them records its draft revision (published before that was recorded): nothing,
      since there's no telling; publish a patch by hand.
    - Otherwise R is newer: V's next patch (26v2.1 -> 26v2.1.1, 26v2.1.1 -> 26v2.1.2).

    `published_from` reads what a published version came from, and `draft_build_id` the
    build R was promoted from; both are called only when V is published."""
    from dcpy.lifecycle import versions

    version, revision = approval.version, approval.revision
    assert revision, f"{approval.product} {version}'s approval isn't a draft's"
    if version not in published_versions:
        return ToPublish(version, False, f"{version} isn't published")
    num = _revision_num(revision)
    records = [
        published_from(v) for v in versions.release_of(version, published_versions)
    ]
    known = [r for r in records if r.revision]
    for r in known:
        if _revision_num(r.revision) == num:  # type: ignore[arg-type]
            return ToPublish(
                None, False, f"draft {revision} is published as {r.version}"
            )
    if not known:
        return ToPublish(
            None,
            False,
            f"no published {version} records its draft revision: publish a patch by hand",
        )
    newest = max(known, key=lambda r: _revision_num(r.revision))  # type: ignore[arg-type]
    if num < _revision_num(newest.revision):  # type: ignore[arg-type]
        return ToPublish(
            None,
            False,
            f"draft {revision} is older than draft {newest.revision}, published as "
            f"{newest.version}",
        )
    build_id = draft_build_id()
    for r in records:
        if build_id and r.build_id == build_id:
            return ToPublish(
                None,
                False,
                f"draft {revision}'s build {build_id} is published as {r.version}",
            )
    return ToPublish(
        versions.next_patch(version, published_versions),
        True,
        f"draft {revision} is newer than draft {newest.revision}, published as "
        f"{newest.version}",
    )


def published_from(product: str, version: str) -> PublishedFrom:
    """What a published version came from: its build_metadata.json's draft revision (or its
    approval's, for one published before the revision was recorded) and build id."""
    from dcpy.lifecycle.builds.artifacts import published

    md = published.get_metadata(product, version)
    revision = md.draft_revision_name or (md.approval and md.approval.revision)
    return PublishedFrom(version, revision or None, md.build_id)


def draft_build_id(product: str, version: str, revision: str) -> str | None:
    """The build a draft revision was promoted from, or None when it isn't recorded or the
    draft is gone."""
    from dcpy.lifecycle.builds.artifacts import drafts

    try:
        return drafts.get_metadata(product, f"{version}.{revision}").build_id
    except FileNotFoundError:
        return None


app = typer.Typer(add_completion=False)


@app.command("list")
def _list(product: str = typer.Argument(None, help="Product. Blank: every product.")):
    """List approvals of drafts, from the approvals connector."""
    for a in sorted(source().approvals(product), key=lambda a: a.time):
        typer.echo(a.model_dump_json())


@app.command("approve")
def _approve(
    product: str,
    version: str,
    revision: str = typer.Argument(..., help="Draft revision label, e.g. 1"),
    approver: str = typer.Option(..., "--approver", help="Who approves it"),
):
    """Approve a draft through the approvals connector, if it takes approvals."""
    typer.echo(source().approve(product, version, revision, approver).model_dump_json())
