def _helpful_links():
    import streamlit as st

    st.subheader("Helpful links")
    st.markdown(
        body="""
        - Open Data page to sign in and publish revisions: https://opendata.cityofnewyork.us/
        - Product metadata: https://github.com/NYCPlanning/data-engineering/tree/main/product-metadata
    """
    )


def versions_cache():
    import streamlit as st

    from dcpy.lifecycle import launch as lc

    from . import helpers

    st.title("Versions Cache")
    st.subheader("Version comparison between published, Bytes and Open Data")
    st.markdown(
        body="""
        This table shows each dataset's newest published version, and its latest versions on Bytes and Open Data, along with links to them.

        The "up to date" column indicates whether the latest version on Open Data is probably the same as the latest version on Bytes, based on a fuzzy comparison of version strings. "Published newer" says whether the newest published version is newer than Open Data's: what distributing would push.
    """
    )
    button_get_versions = st.sidebar.button(
        label="Get versions",
        help="Read the versions from the version cache.",
        use_container_width=True,
    )
    if button_get_versions:
        st.cache_data.clear()
        # Buttons are only True on the run that handles the click, but clicking Distribute
        # below reruns the page, so remember that versions were asked for.
        st.session_state["show_versions"] = True

    if not st.session_state.get("show_versions"):
        st.info("Click the button on the left to display versions.")
    else:
        status = helpers.cache_status()
        if status is None or not status.configured:
            st.warning(
                "The version cache isn't configured here (no version catalog is available), so "
                "no versions can be shown. The nightly `destination_versions` job fills the "
                "cache once it is."
            )
            _helpful_links()
            st.stop()
        else:
            refreshed = (
                status.refreshed_at.strftime("%Y-%m-%d %H:%M UTC")
                if status.refreshed_at
                else "never"
            )
            st.caption(
                f"Versions come from the version cache, last refreshed {refreshed}. The "
                "nightly `destination_versions` job fills it; a dataset it hasn't listed shows "
                "as not cached."
            )
        with st.spinner("Reading product metadata ..."):
            metadata_snapshot = helpers.get_metadata_snapshot()
        with st.spinner("Getting versions from Open Data ..."):
            open_data_versions = helpers.get_open_data_versions(metadata_snapshot.keys)
        with st.spinner("Getting versions from Bytes ..."):
            bytes_versions = helpers.get_bytes_versions(metadata_snapshot.keys)
        with st.spinner("Getting published versions ..."):
            published_versions = helpers.get_published_versions(metadata_snapshot.keys)
        versions = helpers.compare(
            metadata_snapshot, bytes_versions, open_data_versions, published_versions
        )
        st.dataframe(
            versions.reset_index(),
            width="stretch",
            hide_index=True,
            column_config={
                "bytes_url": st.column_config.LinkColumn(
                    "Bytes URL", display_text="URL"
                ),
                "open_data_url": st.column_config.LinkColumn(
                    "Open Data URL", display_text="URL"
                ),
            },
        )

        attention = helpers.needs_attention(versions)

        st.markdown(
            """
            Distributing launches the `distribute` job for the product's newest published
            version, which pushes its dataset packages (package them first with the
            `package_datasets` job). It opens a revision on Open Data but does not publish it —
            sign in to [Open Data](https://opendata.cityofnewyork.us/) to review and publish
            it. A dataset's version on Open Data is read back out of its description, which is
            rendered with the version distributed.
        """
        )

        try:
            client = lc.get_backend()
        except lc.LaunchError as e:
            client = None
            st.error(f"Can't launch runs: {e}")

        last_launch = st.session_state.get("last_distribution_launch")
        if isinstance(last_launch, str):
            st.error(last_launch)
        elif last_launch:
            verb = "Already queued or running" if last_launch.existing else "Launched"
            st.success(
                f"{verb}: {last_launch.job} [{last_launch.run_id}]({last_launch.url})"
            )

        def launch_distribute(group, datasets: list[str]) -> None:
            request = lc.DistributeRequest(
                product=group.product,
                version=group.version,
                datasets=datasets,
                destination_ids=[group.destination_id],
                # Explicit, so a change to the request's default can't make a click here a
                # public publish.
                publish=False,
            )
            try:
                st.session_state["last_distribution_launch"] = lc.launch(
                    "distribute", request, client
                )
            except Exception as e:
                st.session_state["last_distribution_launch"] = (
                    f"Couldn't launch distribute for {group.product}: {e}"
                )

        def render_dispatchable(groups, key_prefix):
            for group in groups:
                datasets = sorted(group.ready["dataset"])
                summary, button = st.columns((6, 1), vertical_alignment="center")
                with summary:
                    st.markdown(
                        f"**{group.product}** `{group.version}` → `{group.destination_id}`"
                    )
                    for row in group.ready.itertuples():
                        st.caption(
                            f"{row.dataset} — published `{row.published_version}`, bytes "
                            f"`{row.bytes_version}`, open data `{row.open_data_versions}`"
                        )
                    for row in group.blocked.itertuples():
                        st.caption(
                            f"⚠️ {row.dataset} — published `{row.published_version}`, bytes "
                            f"`{row.bytes_version}`, open data `{row.open_data_versions}`. "
                            "Nothing published is newer than Open Data's: publish the newer "
                            "version first."
                        )
                with button:
                    if st.button(
                        "Distribute",
                        key=f"{key_prefix}-{group.product}-{group.destination_id}",
                        disabled=client is None or not datasets,
                    ):
                        launch_distribute(group, datasets)
                        st.rerun()

        at_risk = attention.would_lose_version
        if len(at_risk):
            st.warning(
                f"**{len(at_risk)} datasets would lose their version if distributed.** Their Open "
                "Data page shows a version, but product-metadata's description no longer carries "
                "a `Current version:` line — so distributing patches the weaker description over "
                "the live one. Most read as up to date below, which is exactly why this is easy "
                "to miss. Fix the description in product-metadata before distributing these."
            )
            with st.expander(f"Show the {len(at_risk)} at risk"):
                st.dataframe(
                    at_risk[
                        [
                            "product",
                            "dataset",
                            "destination_id",
                            "open_data_versions",
                            "up_to_date",
                        ]
                    ],
                    width="stretch",
                    hide_index=True,
                )

        st.subheader(f"Outdated on Open Data ({len(attention.outdated)})")
        if not attention.outdated:
            st.info(
                "Every dataset with a readable version matches the version on Bytes, and "
                "nothing newer is published."
            )
        render_dispatchable(attention.outdated, "distribute")

        st.subheader(
            f"No version published to Open Data yet ({len(attention.unconfirmed)})"
        )
        st.caption(
            "No version could be read off the Open Data page, but the description does carry a "
            "`Current version:` line — so it has never been stamped, or the fetch failed. These "
            "may already be up to date; distributing publishes the version and makes it readable "
            "from then on."
        )
        render_dispatchable(attention.unconfirmed, "distribute-unconfirmed")

        no_tag = attention.no_version_tag
        st.subheader(f"No version tag in product-metadata ({len(no_tag)})")
        st.caption(
            "These descriptions carry no `Current version:` line, so the published version can "
            "never be read back — distributing will not change that. Add the line in "
            "product-metadata to bring them into the comparison."
        )
        if len(no_tag):
            st.dataframe(
                no_tag[["product", "dataset", "destination_id", "bytes_version"]],
                width="stretch",
                hide_index=True,
            )

    _helpful_links()
