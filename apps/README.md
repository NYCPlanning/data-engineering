# DE Tools apps

The team's apps run on Azure Container Apps from one shared image, `de-apps`, which bakes in this
repo. Each app is a startup script in `docker/entrypoints/`. How the image is built, published and
deployed is in [`docker/README.md`](docker/README.md).

| App | Container app | Entrypoint | Description |
|---|---|---|---|
| **QA** ([`qa/`](qa/)) | `de-tools` | `qa.sh` | Streamlit QA/QAQC app: product comparison pages for PLUTO, DevDB, FacDB, and others |
| **Notebooks** | `de-tools`, at `/notebooks/` | `marimo.sh` | marimo's editor over a shared notebooks folder, seeded from [`../notebooks/marimo/`](../notebooks/marimo/) |
| proxy | `de-tools` | `tools-proxy.sh` | nginx in front of QA and Notebooks; de-tools runs all three as one app ([`docker/README.md`](docker/README.md#de-tools-qa-app-and-marimo)) |
| **Dagster** ([`dagster/`](dagster/)) | `de-dagster`, `de-dagster-runner` | `dagster.sh`, `dagster-runner.sh` | Webserver and daemon; the runner is the code server, where runs execute |

Each container app's URL is `https://<app-name>.itd-data.dcp.nycnet`, e.g. the QA app is at
https://de-tools.itd-data.dcp.nycnet. They're reachable only from CityNet or the VPN.

Also in this folder: [`stack/`](stack/) (a local copy of the Azure Dagster stack),
[`notebook-server/`](notebook-server/) (only the marimo container's dependencies, in the image) and
[`dcpy_integration_tests/`](dcpy_integration_tests/).

## Running locally

### QA app

```bash
cd apps/qa
cp example.env .env   # fill in values
streamlit run src/index.py
```

Access at: http://localhost:8501. To run it from the `de-apps` image instead, see
[`docker/README.md`](docker/README.md#running-locally).

### Dagster

For working on ingest/build pipelines. Requires `dagster` and `dcpy` installed in your environment.

```bash
# From repo root:
uv sync --all-packages
cd apps/dagster
# Set required env vars (see apps/example.env for the full list)
uv run --project .. dagster dev
```

Access at: http://localhost:3000. For the Azure-like stack (Postgres, blob gateway, Azurite), see
[`stack/`](stack/).
