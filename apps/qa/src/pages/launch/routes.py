"""The lifecycle pages: one per job, plus an index at /lifecycle. Streamlit (1.67) doesn't allow a
`/` in a page's url_path, so a job's page is /lifecycle-<job>, not /lifecycle/<job>.

index.py turns these into st.Pages for st.navigation: on a lifecycle page, Streamlit's own sidebar
menu lists them; the QA app keeps its hidden navigation and its own page picker."""

from dataclasses import dataclass


@dataclass(frozen=True)
class Route:
    file: str  # relative to src/
    url_path: str
    title: str
    icon: str  # a Material icon
    description: str  # one line, on the index


INDEX = Route(
    "lifecycle/index.py",
    "lifecycle",
    "Overview",
    ":material/home:",
    "What each job does.",
)

# job -> its page. The order is the menu's.
JOBS = {
    "ingest": Route(
        "lifecycle/ingest.py",
        "lifecycle-ingest",
        "Ingest",
        ":material/download:",
        "Pull a source with its ingest template and archive it to the recipes store.",
    ),
    "build": Route(
        "lifecycle/build.py",
        "lifecycle-build",
        "Build",
        ":material/construction:",
        "Plan, load, transform and export a product, then upload the build.",
    ),
    "promote": Route(
        "lifecycle/promote.py",
        "lifecycle-promote",
        "Promote to Draft",
        ":material/upgrade:",
        "Promote one of a product's builds to a new draft revision for QA.",
    ),
    "publish": Route(
        "lifecycle/publish.py",
        "lifecycle-publish",
        "Publish",
        ":material/publish:",
        "Publish an approved draft: copy it to the published folder.",
    ),
    "package_datasets": Route(
        "lifecycle/package_datasets.py",
        "lifecycle-package_datasets",
        "Package",
        ":material/inventory_2:",
        "Package a published version's datasets from a source (e.g. BYTES) into the published store.",
    ),
    "distribute": Route(
        "lifecycle/distribute.py",
        "lifecycle-distribute",
        "Distribute",
        ":material/share:",
        "Push a published version's dataset packages to their destinations (Open Data, ...).",
    ),
}

# Pages that aren't jobs: they read what the jobs and the version cache hold.
TOOLS = {
    "versions_cache": Route(
        "lifecycle/versions_cache.py",
        "lifecycle-versions_cache",
        "Versions Cache",
        ":material/compare_arrows:",
        "Published, Bytes and Open Data versions from the version cache, and what needs distributing.",
    ),
    "distribution_log": Route(
        "lifecycle/distribution_log.py",
        "lifecycle-distribution_log",
        "Distribution Log",
        ":material/receipt_long:",
        "What has gone out to destinations: receipts and distribute runs, newest first.",
    ),
}

LIFECYCLE_PATHS = {
    INDEX.url_path,
    *(r.url_path for r in JOBS.values()),
    *(r.url_path for r in TOOLS.values()),
}
MENU_SECTION = "Lifecycle"


def nav_position(url_path: str) -> str:
    """Where st.navigation shows its menu for the current page: Streamlit's sidebar menu on a
    lifecycle page; hidden on the QA app, which has its own page picker."""
    return "sidebar" if url_path in LIFECYCLE_PATHS else "hidden"
