"""Launch ingest, build, promote, publish, package and distribute runs on Dagster, a page each.

Ingest, build, package and distribute are forms generated from the job's dcpy launch request, so
they share one code path. Promote lists a product's latest builds instead: pick one, describe it.
Each page lists the recent runs for whichever product or template is picked."""

from datetime import datetime

KEY = "launch"

INTRO = (
    "Start a run on Dagster. Runs for the same product or ingest template never run at the same "
    "time; extra ones wait in the queue. Launching a request identical to a run that's still "
    "queued or running gives you that run instead of another."
)


def _when(ts: float | None) -> datetime | None:
    return datetime.fromtimestamp(ts) if ts else None


def index_page() -> None:
    import streamlit as st

    from . import routes

    st.title("Lifecycle")
    st.markdown(INTRO)
    for job, route in routes.JOBS.items():
        with st.container(border=True):
            st.page_link(
                route.file,
                label=f"**{route.title}**",
                icon=route.icon,
                help=f"Open /{route.url_path}",
            )
            st.caption(route.description)


def job_page(job: str) -> None:
    import streamlit as st

    from dcpy.lifecycle import launch as lc

    from . import routes

    st.title(routes.JOBS[job].title)
    st.markdown(INTRO)

    # The run backend dcpy.gde.setup() registered (Dagster).
    try:
        client = lc.get_backend()
    except lc.LaunchError as e:
        st.error(f"Can't launch runs: {e}")
        return

    if job == "promote":
        _promote_tab(client)
    elif job == "publish":
        _publish_tab(client)
    else:
        _form_tab(job, client)


def _options(job: str, name: str, subject: str | None) -> list[str] | None:
    import streamlit as st

    from . import helpers

    @st.cache_data(ttl=600, show_spinner=False)
    def cached(job: str, name: str, subject: str | None) -> list[str] | None:
        return helpers._options(job, name, subject)

    try:
        return cached(job, name, subject)
    except Exception as e:  # a bad template or metadata file: say so, keep the page up
        st.warning(f"Couldn't list the choices for {name}: {e}")
        return None


def _launched(job: str, run) -> None:
    """Remember the job's last launch, so its page links to it."""
    import streamlit as st

    st.session_state[f"{KEY}_{job}_last"] = run


def _show_launched(job: str, client) -> None:
    """The job's last launch from this session, with its status as the backend has it now."""
    import streamlit as st

    last = st.session_state.get(f"{KEY}_{job}_last")
    if last is not None:
        st.success(_launch_message(last, _live_status(client, last)))


def _live_status(client, run) -> str:
    """The run's status in words, re-read from the backend (as launched, if it can't be)."""
    from . import helpers

    try:
        run = client.run(run.run_id)
    except Exception:
        pass
    return helpers.status_text(run.status, run.current_step)


def _launch_message(run, status: str | None = None) -> str:
    verb = "Already queued or running" if run.existing else "Launched"
    message = f"{verb}: {run.job} [{run.run_id}]({run.url})"
    return f"{message} · {status}" if status else message


def _form_tab(job: str, client) -> None:
    from dataclasses import replace

    import streamlit as st
    from pydantic import ValidationError

    from dcpy.lifecycle import launch as lc
    from dcpy.lifecycle.launch import choices

    from . import helpers

    @st.cache_data(ttl=600, show_spinner=False)
    def needs_version() -> list[str]:
        return choices.templates_taking_version()

    subject_field = helpers.SUBJECT_FIELD[job]
    entered: dict = {}
    # The product or template first: the other dropdowns depend on it.
    subject_value = st.selectbox(
        subject_field.capitalize(),
        _options(job, subject_field, None) or [],
        index=None,
        placeholder=f"Choose a {subject_field}",
        key=f"{KEY}_{job}_{subject_field}",
    )
    entered[subject_field] = subject_value
    if job == "ingest" and subject_value:
        if subject_value in needs_version():
            st.caption(f"`{subject_value}` needs a version.")

    options = _options
    blocked = None  # why the page won't launch, whatever's entered
    versions: list[str] | None = None
    # The grid versions (an ingest template's, or a product's built here), when there's a grid:
    # picked from, or another typed.
    grid = None
    # The product's current_version in product metadata: the default for distribution jobs,
    # and for a product without a grid.
    current = None
    if subject_value and job != "ingest":
        current = _current_version(subject_value)
    if job in helpers.DISTRIBUTION_JOBS and subject_value:
        versions, blocked = _published_versions(subject_value, job)
    if job == "ingest" and subject_value:
        grid = _grid_versions(subject_value)
    elif job in helpers.GRID_JOBS and subject_value:
        grid = _product_grid_versions(subject_value)
    if grid:
        versions = grid.versions
    if versions is not None:

        def options(j: str, name: str, subject: str | None) -> list[str] | None:
            if name == "version":
                return versions or None
            return _options(j, name, subject)

    fields = helpers.form_fields(job, subject_value, options=options)
    if job in helpers.DISTRIBUTION_JOBS:
        # The page always names the version (the request may leave it to product metadata):
        # the current one when it's published (or when they can't be listed), else the newest.
        if versions is None or current in versions:
            default = current
        else:
            default = (versions or [None])[0]
        fields = [
            replace(f, required=True, default=default) if f.name == "version" else f
            for f in fields
        ]
    elif grid:
        # A template's next version to archive, a product's next to build.
        fields = [
            replace(f, default=grid.default) if f.name == "version" else f
            for f in fields
        ]
    elif current:
        fields = [
            replace(f, default=current) if f.name == "version" else f for f in fields
        ]
    # A build from an earlier build has its version: picked further down, read ahead here.
    from_build = (
        st.session_state.get(f"{KEY}_{job}_from_build_{subject_value}")
        if job == "build" and subject_value
        else None
    )
    if from_build:
        try:
            fields = helpers.from_build_fields(fields, from_build)
        except ValueError:  # not a build id: the request's validation says so
            pass
    for f in fields:
        if f.name == subject_field:
            continue
        key = f"{KEY}_{job}_{f.name}"
        if (
            job in helpers.DISTRIBUTION_JOBS
            and f.name == "version"
            and f.kind == "text"
        ):
            key += "_text"  # typed, when the published versions can't be listed
        if f.name == "version" and (
            grid or (current and job not in helpers.DISTRIBUTION_JOBS)
        ):
            key += f"_{subject_value}"  # each starts at its template's or product's default
        if f.name == "version" and from_build:
            key += f"_from_{from_build}"  # shows that build's version
        if f.name == "from_build":
            key += f"_{subject_value}"  # each product's own builds
        label = f.label + ("" if f.required else " (optional)")
        if f.kind == "bool":
            entered[f.name] = st.checkbox(
                label, value=bool(f.default), help=f.help, key=key
            )
        elif f.kind == "choice":
            opts = list(f.options)
            index = opts.index(f.default) if f.default in opts else None
            on_grid = bool(grid) and f.name == "version"
            done = grid.archived if on_grid else frozenset()
            mark = f" ({grid.done_label})" if on_grid else ""
            entered[f.name] = st.selectbox(
                label,
                opts,
                index=index,
                help=f.help + (helpers.TYPED_VERSION_HELP if on_grid else ""),
                key=key,
                disabled=f.disabled,
                format_func=lambda v, d=done, m=mark: f"{v}{m}" if v in d else v,
                # a version off the grid, e.g. a patch: typed
                accept_new_options=on_grid,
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

    # A version typed (or picked) outside the scheme the template or product declares: what
    # archiving, planning and publishing would refuse. A dry run doesn't check it, nor a build
    # from a build, whose version is that build's.
    version_error = None
    if (
        job in helpers.CHECKED_VERSION_JOBS
        and subject_value
        and (entered.get("version") or "").strip()
        and not entered.get("dry_run")
        and not from_build
    ):
        version_error = _version_error(job, subject_value, entered["version"].strip())
        if version_error:
            st.error(version_error)

    if job == "distribute" and subject_value:
        _resolved_destinations(subject_value, entered)

    config: dict = {}
    if job == "build" and subject_value and from_build:
        st.caption(
            f"Built from {from_build}: its transform output, inputs and config, packaged and "
            "QA'd again with the current recipe's package section and product metadata, as "
            "a new build. No plan, load or transform."
        )
    elif job == "build" and subject_value:
        config = _config_section(subject_value, entered.get("recipe_file") or "recipe")

    request = None
    error: Exception | str | None = None
    values = helpers.request_values(fields, entered)
    if config:
        values["config"] = config
    missing = [f.label for f in fields if f.required and f.name not in values]
    try:
        request = lc.validate(job, values)
    except (ValidationError, ValueError) as e:
        error = e
    if missing and request is not None:
        request, error = None, f"{', '.join(missing)} required"
    if version_error:
        request, error = None, version_error
    if blocked:
        st.warning(blocked)
        request, error = None, blocked

    active = None
    if request is not None:
        try:
            active = lc.active_run(job, request, client)
        except Exception as e:  # the backend's down: say so, don't break the page
            st.warning(f"Couldn't check for a matching run: {e}")

    # Our own launch is reported by _show_launched ("Launched: ..."). The matching-run note is
    # for an in-flight run of the same request that this session didn't just start.
    last = st.session_state.get(f"{KEY}_{job}_last")
    ours = active is not None and last is not None and last.run_id == active.run_id
    if active and not ours:
        st.info(
            f"A run with these exact settings is already {_live_status(client, active)}: "
            f"[{active.run_id}]({active.url}). Launching again would give you that run."
        )
    elif (
        active is None
        and error is not None
        and subject_value
        and error is not version_error  # shown already, by the field
    ):
        st.caption(f"Not launchable yet: {error}")

    if (
        job == "build"
        and subject_value
        and not from_build
        and _has_config(subject_value, entered)
    ):
        st.markdown(f"**Config:** {helpers.config_summary(config)}")

    if st.button(
        "Launch",
        type="primary",
        disabled=request is None or active is not None,
        key=f"{KEY}_{job}_go",
    ):
        try:
            run = lc.launch(job, request, client)
        except Exception as e:
            st.error(f"Launch failed: {e}")
        else:
            _launched(job, run)
            st.rerun()

    _show_launched(job, client)
    _recent_runs(client, job, helpers.subject(job, entered))


def _has_config(product: str, entered: dict) -> bool:
    import streamlit as st

    recipe_file = entered.get("recipe_file") or "recipe"
    prefix = _config_key(product, recipe_file, "")
    return any(k.startswith(prefix) for k in st.session_state)


def _config_key(product: str, recipe_file: str, key: str) -> str:
    return f"{KEY}_build_config_{product}_{recipe_file}_{key}"


def _config_section(product: str, recipe_file: str) -> dict:
    """The recipe's build config, a control per key; returns the non-default values (what the
    request sends). Nothing for a recipe without config."""
    import streamlit as st

    from . import helpers

    @st.cache_data(ttl=60, show_spinner=False)
    def declared_config(product: str, recipe_file: str) -> dict:
        return helpers.declared_config(product, recipe_file)

    try:
        declared = declared_config(product, recipe_file)
    except Exception as e:  # a recipe this can't read: launch without config
        st.warning(f"Couldn't read {product}'s build config: {e}")
        return {}
    if not declared:
        return {}

    keys = {k: _config_key(product, recipe_file, k) for k in declared}
    for k, d in declared.items():  # first time: the defaults
        st.session_state.setdefault(keys[k], d["default"])

    def reset() -> None:
        for k, d in declared.items():
            st.session_state[keys[k]] = d["default"]

    values = {k: st.session_state[keys[k]] for k in declared}
    changed = helpers.config_overrides(declared, values)
    with st.expander(f"Config ({len(declared)})", expanded=bool(changed)):
        st.caption(
            "The recipe's build config. Changed values are marked; only they are sent."
        )
        st.button("Reset to defaults", key=f"{KEY}_build_config_reset", on_click=reset)
        columns = st.columns(2)
        for i, (k, d) in enumerate(declared.items()):
            default = d["default"]
            is_changed = k in changed
            label = f":orange[**{k}**] · default `{default!r}`" if is_changed else k
            help = f"{d['description']} Default: `{default!r}`."
            with columns[i % 2]:
                match d["type"]:
                    case "bool":
                        st.checkbox(label, key=keys[k], help=help)
                    case "int":
                        st.number_input(label, step=1, key=keys[k], help=help)
                    case "float":
                        st.number_input(label, key=keys[k], help=help, format="%g")
                    case "choice":
                        st.selectbox(label, d["options"], key=keys[k], help=help)
                    case _:
                        st.text_input(label, key=keys[k], help=help)
    values = {k: st.session_state[keys[k]] for k in declared}
    return helpers.config_overrides(declared, values)


def _published_versions(
    product: str, job: str = "distribute"
) -> tuple[list[str] | None, str | None]:
    """The product's published versions in the publishing store, newest first, and why there
    are none. (None, None) when the store can't be read: the version is typed then."""
    import streamlit as st

    from dcpy.lifecycle.launch import choices

    @st.cache_data(ttl=60, show_spinner=False)
    def cached(product: str) -> list[str]:
        return choices.published_versions(product)

    try:
        versions = cached(product)
    except Exception as e:  # the store can't be read: type the version instead
        st.caption(f"Couldn't list {product}'s published versions ({e}); type one.")
        return None, None
    if not versions:
        return (
            [],
            f"There are no published versions of {product} to {job.split('_')[0]}.",
        )
    return versions, None


def _grid_versions(template: str):
    """The template's grid versions (choices.ingest_grid_versions), or None when it has no
    grid or the store can't be read: the version is typed then."""
    import streamlit as st

    from dcpy.lifecycle.launch import choices

    @st.cache_data(ttl=60, show_spinner=False)
    def cached(template: str):
        return choices.ingest_grid_versions(template)

    try:
        return cached(template)
    except Exception as e:  # the store can't be read: type the version instead
        st.caption(f"Couldn't list {template}'s grid versions ({e}); type one.")
        return None


def _current_version(product: str) -> str | None:
    """The product's current_version in product metadata (choices.current_version), or None
    when it has none in its scheme, or the metadata can't be read."""
    import streamlit as st

    from dcpy.lifecycle.launch import choices

    @st.cache_data(ttl=600, show_spinner=False)
    def cached(product: str) -> str | None:
        return choices.current_version(product)

    try:
        return cached(product)
    except Exception as e:  # bad metadata: no default, keep the page up
        st.caption(f"Couldn't read {product}'s current version ({e}).")
        return None


def _product_grid_versions(product: str):
    """The product's grid versions (choices.product_grid_versions), or None when it has no
    grid or the publishing store can't be read: the version is typed then."""
    import streamlit as st

    from dcpy.lifecycle.launch import choices

    @st.cache_data(ttl=60, show_spinner=False)
    def cached(product: str):
        return choices.product_grid_versions(product)

    try:
        return cached(product)
    except Exception as e:  # the store can't be read: type the version instead
        st.caption(f"Couldn't list {product}'s grid versions ({e}); type one.")
        return None


def _version_error(job: str, subject: str, version: str) -> str | None:
    """Why `version` won't do for the template or product (choices.validate_version), or
    None. A check that can't run (a template it can't read) doesn't block the launch."""
    from dcpy.lifecycle.launch import choices

    try:
        choices.validate_version(job, subject, version)
    except ValueError as e:
        return f"Version {version!r}: {e}"
    except Exception:
        return None
    return None


def _resolved_destinations(product: str, entered: dict) -> None:
    """Which destinations the filters picked so far resolve to, as a dry run lists them."""
    import pandas as pd
    import streamlit as st

    from dcpy.lifecycle.distribute.requests import MAX_DESTINATIONS
    from dcpy.lifecycle.launch import choices

    @st.cache_data(ttl=600, show_spinner=False)
    def cached(product: str, filters: tuple[tuple[str, tuple[str, ...]], ...]):
        return choices.distribute_destinations(
            product, **{k: list(v) for k, v in filters}
        )

    names = ["datasets", "destination_ids", "destination_tags", "destination_types"]
    filters = tuple((n, tuple(entered.get(n) or [])) for n in names)
    try:
        paths = cached(product, filters)
    except Exception as e:
        st.warning(f"Couldn't resolve the destinations: {e}")
        return
    if not paths:
        st.warning("These filters match no destinations: the run would fail.")
        return
    if len(paths) > MAX_DESTINATIONS:
        st.warning(
            f"These filters match {len(paths)} destinations, more than a run takes "
            f"({MAX_DESTINATIONS}): narrow them."
        )
    with st.expander(f"Distributes to {len(paths)} destination(s)", expanded=True):
        st.dataframe(
            pd.DataFrame(
                [p.split(".")[1:] for p in paths], columns=["dataset", "destination"]
            ),
            hide_index=True,
            width="stretch",
        )


def _promote_tab(client) -> None:
    import streamlit as st

    from . import helpers

    job = "promote"
    product = st.selectbox(
        "Product",
        _options(job, "product", None) or [],
        index=None,
        placeholder="Choose a product",
        key=f"{KEY}_{job}_product",
    )
    _show_launched(job, client)
    if not product:
        st.caption("Choose a product to see its builds.")
        return

    n = st.number_input(
        "Builds to show",
        min_value=1,
        max_value=100,
        value=helpers.PROMOTE_BUILDS_SHOWN,
        key=f"{KEY}_{job}_n",
    )

    @st.cache_data(ttl=60, show_spinner="Reading builds ...")
    def summaries(product: str, n: int) -> list[helpers.BuildSummary]:
        return helpers.build_summaries(product, n)

    try:
        builds = summaries(product, int(n))
    except Exception as e:
        st.warning(f"Couldn't list {product}'s builds: {e}")
        builds = []

    open_key = f"{KEY}_{job}_open"
    if not builds:
        st.caption(f"No builds of {product} yet.")
    else:
        st.caption("Newest first. Promote a build to make it a new draft revision.")
    for build in builds:
        _build_card(product, build)

    # Kept in session state (not only the click) so the dialog survives its own reruns.
    opened = st.session_state.get(open_key)
    if opened and opened[0] == product:
        _promote_dialog(client, *opened)

    _recent_runs(client, job, ("product", product), collapsed=True)


def _build_card(product: str, build) -> None:
    """One build: what it is, its config (warning on non-defaults), and its Promote button."""
    import streamlit as st

    with st.container(border=True):
        about, action = st.columns([5, 1], vertical_alignment="center")
        with about:
            when = build.built_at.strftime("%Y-%m-%d %H:%M") if build.built_at else "?"
            st.markdown(
                f"**`{build.build_id}`** · version **{build.version or '?'}** · built {when}"
            )
            details = []
            if build.commit:
                details.append(f"commit `{build.commit[:10]}`")
            if build.run_url:
                details.append(f"[build run]({build.run_url})")
            if build.resolved_config:
                config = ", ".join(
                    f"`{k}={v!r}`" for k, v in build.resolved_config.items()
                )
                details.append(f"config {config}")
            if details:
                st.caption(" · ".join(details))
            for key, (value, default) in build.non_default_config.items():
                st.warning(
                    f"Built with non-default config: `{key}={value!r}` "
                    f"(the recipe's default is `{default!r}`). Check it's meant to be promoted.",
                    icon=":material/warning:",
                )
            if build.error:
                st.caption(build.error)
        with action:
            if build.drafts:
                st.markdown(
                    "Promoted to " + ", ".join(f"`{d}`" for d in build.drafts),
                    help="A build is promoted once. Its draft records the build it came "
                    "from (drafts promoted before that was recorded can't say).",
                )
            else:
                st.button(
                    "Promote",
                    key=f"{KEY}_promote_build_{build.build_id}",
                    on_click=_open_promote,
                    args=(product, build.build_id),
                    type="primary",
                )


def _open_promote(product: str, build_id: str) -> None:
    """A fresh dialog for the build: no description, nothing sent yet."""
    import streamlit as st

    st.session_state[f"{KEY}_promote_open"] = (product, build_id)
    st.session_state.pop(f"{KEY}_promote_sent", None)
    st.session_state.pop(f"{KEY}_promote_summary", None)
    st.session_state.pop(f"{KEY}_promote_request_review", None)


def _promote_dialog(client, product: str, build_id: str) -> None:
    import streamlit as st
    from pydantic import ValidationError

    from dcpy.lifecycle import launch as lc

    from . import helpers

    job = "promote"
    open_key = f"{KEY}_{job}_open"
    sent_key = f"{KEY}_{job}_sent"

    def close() -> None:
        st.session_state.pop(open_key, None)
        st.session_state.pop(sent_key, None)

    @st.dialog("Promote build", on_dismiss=close)
    def dialog() -> None:
        st.markdown(f"**{product}** build `{build_id}`, to a new draft revision.")
        typed, shown = st.columns([3, 2], vertical_alignment="bottom")
        with typed:
            description = st.text_input(
                "Description",
                max_chars=helpers.SUMMARY_MAX,
                placeholder="e.g. Fixes bad BBLs",
                help="Names the draft revision after its number, as a slug: `Fixes bad BBLs` "
                "makes `2-fixes-bad-bbls`. Optional.",
                key=f"{KEY}_{job}_summary",
            )
        summary = helpers.slugify(description)
        with shown:
            st.markdown(
                f"Slug: `{summary}`" if summary else "Slug: none",
                help="What's submitted: lowercase, dashes for anything but letters and digits.",
            )
        request_review = st.checkbox(
            "Open a QA issue",
            value=True,
            help="Requests the draft's review: opens its QA issue on GitHub, a sub-issue of "
            "the version's data update issue when there's one. Approve the draft by "
            "labeling that issue.",
            key=f"{KEY}_{job}_request_review",
        )
        if st.session_state.get(sent_key) is None and st.button(
            "Submit", type="primary", key=f"{KEY}_{job}_submit"
        ):
            try:
                request = lc.validate(
                    job,
                    {
                        "product": product,
                        "build_id": build_id,
                        "summary": summary,
                        "request_review": request_review,
                    },
                )
                run = lc.launch(job, request, client)
            except (ValidationError, ValueError) as e:
                st.error(f"Not launchable: {e}")
            except Exception as e:
                st.error(f"Launch failed: {e}")
            else:
                st.session_state[sent_key] = run
                _launched(job, run)
        sent = st.session_state.get(sent_key)
        if sent is not None:
            st.success(_launch_message(sent))
            if st.button("Close", key=f"{KEY}_{job}_close"):
                close()
                st.rerun()

    dialog()


def _publish_tab(client) -> None:
    import streamlit as st

    from . import helpers

    job = "publish"
    st.caption(
        "The approval sensor publishes approved drafts on its own. Publishing from here is a "
        "manual override."
    )
    product = st.selectbox(
        "Product",
        _options(job, "product", None) or [],
        index=None,
        placeholder="Choose a product",
        key=f"{KEY}_{job}_product",
    )
    _show_launched(job, client)
    if not product:
        st.caption("Choose a product to see its drafts.")
        return

    n = st.number_input(
        "Drafts to show",
        min_value=1,
        max_value=100,
        value=helpers.PROMOTE_BUILDS_SHOWN,
        key=f"{KEY}_{job}_n",
    )

    @st.cache_data(ttl=60, show_spinner="Reading drafts ...")
    def summaries(product: str, n: int) -> list[helpers.DraftSummary]:
        return helpers.draft_summaries(product, n)

    try:
        drafts = summaries(product, int(n))
    except Exception as e:
        st.warning(f"Couldn't list {product}'s drafts: {e}")
        drafts = []
    if not drafts:
        st.caption(f"No drafts of {product} yet.")
    else:
        st.caption("Newest first.")
    published_versions = {p for d in drafts for p in d.published_as}
    for draft in drafts:
        _draft_card(product, draft)

    opened = st.session_state.get(f"{KEY}_{job}_open")
    if opened and opened[0] == product:
        _publish_dialog(client, *opened, already_published=published_versions)

    _recent_runs(client, job, ("product", product), collapsed=True)


def _draft_card(product: str, draft) -> None:
    """One draft revision: its build, its approval, and Publish (unless it's published)."""
    import streamlit as st

    with st.container(border=True):
        about, action = st.columns([5, 1], vertical_alignment="center")
        with about:
            st.markdown(f"**{draft.version}** / **{draft.revision}**")
            details = []
            if draft.build_id:
                details.append(f"from build `{draft.build_id}`")
            if draft.built_at:
                details.append(f"built {draft.built_at.strftime('%Y-%m-%d %H:%M')}")
            if draft.commit:
                details.append(f"commit `{draft.commit[:10]}`")
            if details:
                st.caption(" · ".join(details))
            if draft.approval:
                a = draft.approval
                link = f" ([QA issue]({a['link']}))" if a.get("link") else ""
                st.markdown(
                    f":green[:material/check_circle: Approved] by {a['approver']}, "
                    f"{a['time']:%Y-%m-%d %H:%M}{link}"
                )
            else:
                st.markdown(":gray[Not approved]")
            if draft.error:
                st.caption(draft.error)
        with action:
            if draft.published_as:
                st.markdown(
                    "Published as " + ", ".join(f"`{v}`" for v in draft.published_as)
                )
            else:
                st.button(
                    "Publish",
                    key=f"{KEY}_publish_draft_{draft.version}_{draft.revision}",
                    on_click=_open_publish,
                    args=(product, draft.version, draft.revision),
                    type="primary",
                )


def _open_publish(product: str, version: str, revision: str) -> None:
    import streamlit as st

    st.session_state[f"{KEY}_publish_open"] = (product, version, revision)
    st.session_state.pop(f"{KEY}_publish_sent", None)


def _publish_dialog(
    client, product: str, version: str, revision: str, already_published: set[str]
) -> None:
    """The draft's PublishRequest: product, version and revision fixed by the card, the rest
    (is_patch, ...) asked here."""
    import streamlit as st
    from pydantic import ValidationError

    from dcpy.lifecycle import launch as lc

    from . import helpers

    job = "publish"
    open_key = f"{KEY}_{job}_open"
    sent_key = f"{KEY}_{job}_sent"
    fixed = {
        "product": product,
        "version": version,
        "draft_revision_num": helpers.revision_num(revision),
    }

    def close() -> None:
        st.session_state.pop(open_key, None)
        st.session_state.pop(sent_key, None)

    @st.dialog("Publish draft", on_dismiss=close)
    def dialog() -> None:
        st.markdown(f"**{product}** draft **{version} / {revision}**, to published.")
        if version in already_published:
            st.info(f"{version} is already published: publish this one as a patch.")
        entered: dict = {}
        fields = [
            f
            for f in helpers.form_fields(job, product, options=lambda *_: None)
            if f.name not in fixed and not f.disabled
        ]
        for f in fields:
            key = f"{KEY}_{job}_dialog_{f.name}"
            if f.kind == "bool":
                entered[f.name] = st.checkbox(
                    f.label, value=bool(f.default), help=f.help, key=key
                )
            else:
                entered[f.name] = st.text_input(f.label, help=f.help, key=key)
        if st.session_state.get(sent_key) is None and st.button(
            "Publish", type="primary", key=f"{KEY}_{job}_submit"
        ):
            try:
                values = {**fixed, **helpers.request_values(fields, entered)}
                run = lc.launch(job, lc.validate(job, values), client)
            except (ValidationError, ValueError) as e:
                st.error(f"Not launchable: {e}")
            except Exception as e:
                st.error(f"Launch failed: {e}")
            else:
                st.session_state[sent_key] = run
                _launched(job, run)
        sent = st.session_state.get(sent_key)
        if sent is not None:
            st.success(_launch_message(sent))
            if st.button("Close", key=f"{KEY}_{job}_close"):
                close()
                st.rerun()

    dialog()


def _recent_runs(
    client, job: str, who: tuple[str, str] | None, collapsed: bool = False
) -> None:
    """The job's recent runs for the product or template, in an expander when `collapsed`."""
    import streamlit as st

    from . import helpers

    st.divider()
    if not who:
        st.caption(f"Choose a {helpers.SUBJECT_FIELD[job]} to see its recent runs.")
        return
    title = f"Recent {job} runs: {who[1]}"
    if collapsed:
        with st.expander(title, expanded=False):
            _runs_table(client, job, who)
    else:
        st.subheader(title)
        _runs_table(client, job, who)


def _runs_table(client, job: str, who: tuple[str, str]) -> None:
    import pandas as pd
    import streamlit as st

    from . import helpers

    if st.button("Refresh", key=f"{KEY}_{job}_refresh"):
        st.rerun()
    try:
        runs = client.runs(tags={who[0]: who[1]}, job=job, limit=15)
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
                    "status": helpers.status_text(r.status, r.current_step),
                    # A build with non-default config is tagged config=custom.
                    **(
                        {"config": "custom" if r.tags.get("config") == "custom" else ""}
                        if job == "build"
                        else {}
                    ),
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
