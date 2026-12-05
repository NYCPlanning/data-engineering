# Data Engineering Quality Control and Assurance Application

This web application displays charts and tables to assess the consistency, quality and completeness of a particular build of one of data engineering's data products.

The deployed app is at [de-tools.itd-data.dcp.nycnet](https://de-tools.itd-data.dcp.nycnet) (CityNet or VPN only). It runs on Azure Container Apps from the `de-apps` image; see [apps/docker/README.md](../docker/README.md).

It's written in Python using the [streamlit](https://streamlit.io/) framework.

## Product pages

A product's page is where a builder or QA reviewer starts. It should show the review artifacts that matter most, so they can begin on the page and open the files only when they need a closer look.

- When a build writes a file for review (usually a csv or a geospatial file in the build's `review/` folder), show it on the page or link to it from there. If a file isn't worth showing, ask whether the build needs to write it.
- Lead with what needs a look, like records that lost a value since the last version. Summary charts come after.
- Published versions and older builds may not have a newer review file. Show a note when a file is missing instead of failing.

The CPDB page (`src/pages/cpdb/`) is an example.

## Dev

To test changes, run the app locally using the devcontainer (especially via VS Code):

1. From a dev container terminal, navigate to `apps/qa/` and run `streamlit run src/index.py`

2. If in VS Code, a popup should appear with an option to navigate to the site in a browser

3. If an error of `Access to localhost was denied` appears in the browser, try navigating to `127.0.0.1:8501` rather than `localhost:8501`

If running GRU qaqc, or working at all on github api functionality, you'll need a [personal access token](https://docs.github.com/en/authentication/keeping-your-account-and-data-secure/creating-a-personal-access-token). The app assumes its stored in the env variable `GHP_TOKEN`.
