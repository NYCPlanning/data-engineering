"""The lifecycle pages: one per job, plus an index at /lifecycle. Streamlit (1.67) doesn't allow a
`/` in a page's url_path, so a job's page is /lifecycle-<job>, not /lifecycle/<job>."""

INDEX = ("lifecycle/index.py", "lifecycle", "Lifecycle")

# (job, page file relative to src/, url_path). The order is the sidebar's.
JOB_PAGES = [
    (job, f"lifecycle/{job}.py", f"lifecycle-{job}")
    for job in ["ingest", "build", "promote", "publish", "distribute"]
]
