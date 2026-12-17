"""Approvals: who approved a product's draft for publishing, when, and where it's recorded.

An approval names one draft revision (`<product>/<version>/draft/<revision>/`). Where approvals
come from is a connector, an `ApprovalSource`, registered like any other and looked up by name:
`DCPY_APPROVALS_CONNECTOR`, by default `approvals`. Publishing records the approval of the draft
it publishes in the published version's build metadata.

Promoting a build asks the same source for a review of the new draft (`request_review`), so
reviewers find it where they approve it. A source that takes no requests ignores it. A request
that fails raises: promote checks first (`check_review_requests`), so a source missing its
configuration fails before anything is promoted.

    dcpy lifecycle approvals list template
    dcpy lifecycle approvals approve template 24Q3 1 --approver me
"""

from abc import ABC, abstractmethod
from datetime import datetime

import typer
from pydantic import BaseModel

from dcpy.connectors.registry import GenericConnector
from dcpy.lifecycle import config
from dcpy.utils.logging import logger


class Approval(BaseModel, extra="forbid"):
    product: str
    version: str
    # The draft revision's label, e.g. `1` or `2-fixes`. None on an approval that isn't a
    # draft's: a collected product's upload (dcpy.lifecycle.builds.collect).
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
