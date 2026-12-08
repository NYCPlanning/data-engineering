"""Launch ingest, build, promote, publish and distribute runs on Dagster.

One page for all five jobs: each form is generated from the job's dcpy launch request, so they
share one code path, and the runs list follows whichever product or template is picked."""

from datetime import datetime

KEY = "launch"


def _when(ts: float | None) -> datetime | None:
    return datetime.fromtimestamp(ts) if ts else None


def launch() -> None:
    import pandas as pd
    import streamlit as st
    from pydantic import ValidationError

    from dcpy.lifecycle.launch import choices
    from dcpy.lifecycle.launch import dagster as dg

    from . import helpers

    @st.cache_data(ttl=600, show_spinner=False)
    def options(job: str, name: str, product: str | None) -> list[str] | None:
        return helpers._options(job, name, product)

    @st.cache_data(ttl=600, show_spinner=False)
    def needs_version() -> list[str]:
        return choices.templates_taking_version()

    st.title("Launch")
    st.markdown(
        "Start a run on Dagster. Runs for the same product or ingest template never run at "
        "the same time; extra ones wait in the queue. Launching a request identical to a run "
        "that's still queued or running gives you that run instead of another."
    )

    try:
        client = dg.DagsterClient()
    except dg.LaunchError as e:
        st.error(f"Can't reach Dagster: {e}")
        return

    job = st.radio("Job", helpers.JOBS, horizontal=True, key=f"{KEY}_job")
    subject_field = helpers.SUBJECT_FIELD[job]

    entered: dict = {}
    # The product or template first: the other dropdowns depend on it.
    subject_value = st.selectbox(
        subject_field.capitalize(),
        options(job, subject_field, None) or [],
        index=None,
        placeholder=f"Choose a {subject_field}",
        key=f"{KEY}_{job}_{subject_field}",
    )
    entered[subject_field] = subject_value
    product = subject_value if subject_field == "product" else None
    if job == "ingest" and subject_value:
        if subject_value in needs_version():
            st.caption(f"`{subject_value}` needs a version.")

    fields = helpers.form_fields(job, product, options=options)
    for f in fields:
        if f.name == subject_field:
            continue
        key = f"{KEY}_{job}_{f.name}"
        label = f.label + ("" if f.required else " (optional)")
        if f.kind == "bool":
            entered[f.name] = st.checkbox(
                label, value=bool(f.default), help=f.help, key=key
            )
        elif f.kind == "choice":
            opts = list(f.options)
            index = opts.index(f.default) if f.default in opts else None
            entered[f.name] = st.selectbox(
                label, opts, index=index, help=f.help, key=key, disabled=f.disabled
            )
        elif f.kind == "multichoice":
            entered[f.name] = st.multiselect(
                label, list(f.options), help=f.help, key=key, disabled=f.disabled
            )
        else:
            hint = "comma-separated" if f.kind == "list" else None
            entered[f.name] = st.text_input(
                label,
                value="" if f.default in (None, []) else str(f.default),
                help=f.help,
                key=key,
                disabled=f.disabled,
                placeholder=hint,
            )

    request = None
    error = None
    try:
        request = dg.validate(job, helpers.request_values(fields, entered))
    except (ValidationError, ValueError) as e:
        error = e

    active = None
    if request is not None:
        try:
            active = client.active_run(job, request)
        except Exception as e:  # Dagster down: say so, don't break the page
            st.warning(f"Couldn't check Dagster for a matching run: {e}")

    if active:
        st.info(
            f"A matching run is {active.status.lower()}: [{active.run_id}]({active.url})"
        )
    elif error is not None and subject_value:
        st.caption(f"Not launchable yet: {error}")

    if st.button(
        "Launch",
        type="primary",
        disabled=request is None or active is not None,
        key=f"{KEY}_go",
    ):
        try:
            run = client.launch(job, request)
        except Exception as e:
            st.error(f"Launch failed: {e}")
        else:
            st.session_state[f"{KEY}_last"] = run
            st.rerun()

    last = st.session_state.get(f"{KEY}_last")
    if last is not None:
        verb = "Already running" if last.existing else "Launched"
        st.success(f"{verb}: {last.job} [{last.run_id}]({last.url})")

    st.divider()
    who = helpers.subject(job, entered)
    if not who:
        st.caption(f"Choose a {subject_field} to see its recent runs.")
        return
    st.subheader(f"Recent runs: {who[1]}")
    if st.button("Refresh", key=f"{KEY}_refresh"):
        st.rerun()
    try:
        runs = client.runs(tags={who[0]: who[1]}, limit=15)
    except Exception as e:
        st.warning(f"Couldn't list runs: {e}")
        return
    if not runs:
        st.caption("No runs yet.")
        return
    st.dataframe(
        pd.DataFrame(
            [
                {
                    "run": r.url,
                    "job": r.job,
                    "status": r.status,
                    "created": _when(r.created),
                    "ended": _when(r.ended),
                }
                for r in runs
            ]
        ),
        column_config={
            "run": st.column_config.LinkColumn("run", display_text=r"runs/(.{8})"),
        },
        hide_index=True,
        width="stretch",
    )
