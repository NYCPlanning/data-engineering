"""DCP's registrations: connectors (the edm.* stores, sources, SFTP hosts), version schemes,
ingest groups and the run backend. `dcpy.gde.setup()` runs `register` once per process.

The edm.* stores are S3 buckets reached through the AWS_* environment: Azure Blob, through the
versitygw S3 gateway. Connectors are built on first lookup, and their env vars are read then, so
an unset one only matters to the connector that uses it."""

import os
from collections.abc import Callable
from pathlib import Path
from typing import Any

from dcpy.connectors.esri.arcgis_feature_service import ArcGISFeatureServiceConnector
from dcpy.connectors.filesystem import Connector as LocalFileConnector
from dcpy.connectors.registry import ConnectorConfigError
from dcpy.connectors.s3 import S3Connector
from dcpy.connectors.sftp import SFTPConnector
from dcpy.connectors.socrata.connector import SocrataConnector
from dcpy.connectors.web import WebConnector
from dcpy.gde import factories
from dcpy.gde import versions as gde_versions
from dcpy.gde.connectors.bytes import BytesConnector
from dcpy.gde.connectors.checkbook_nyc import CheckbookNYCConnector
from dcpy.gde.connectors.gis import GisDatasetsConnector
from dcpy.gde.connectors.github_approvals import GitHubIssueApprovals
from dcpy.gde.connectors.open_data_nyc import OpenDataConnector
from dcpy.gde.connectors.usfws_wetlands import USFWSWetlandsConnector
from dcpy.gde.connectors.web_scrapers.doe_lcgms import DOELCGMSConnector
from dcpy.gde.connectors.web_scrapers.foodbankny import FoodBankNYConnector
from dcpy.gde.connectors.web_scrapers.myschools_nyc import MySchoolsNYCConnector
from dcpy.gde.connectors.web_scrapers.nycdoc import NYCDOCConnector
from dcpy.gde.connectors.web_scrapers.usps import USPSLocationsConnector
from dcpy.lifecycle import versions
from dcpy.lifecycle.builds import engine as build_engine
from dcpy.lifecycle.connector_registry import connectors
from dcpy.lifecycle.destination_files import ProductFilesConnector
from dcpy.lifecycle.ingest.groups import IngestGroup, register_group
from dcpy.lifecycle.launch import runs as launch_runs
from dcpy.lifecycle.launch.runs import RunBackend
from dcpy.lifecycle.stores.connectors import (
    BuildsConnector,
    DraftsConnector,
    PlanConnector,
    PublishedConnector,
)
from dcpy.utils.engines import Engine

ORIGIN = "dcpy.gde"


### Environment
def env(name: str, default: str = "") -> str:
    """`name`, or `default` when it's unset or empty."""
    return os.environ.get(name) or default


def env_if_unset(name: str, default: str) -> str:
    """`name`, or `default` only when it's unset: set and empty stays empty."""
    value = os.environ.get(name)
    return default if value is None else value


def require(name: str) -> str:
    """`name`; a ConnectorConfigError when it's unset."""
    value = os.environ.get(name)
    if value is None:
        raise ConnectorConfigError(f"Environment variable {name} isn't set")
    return value


# Azure's buckets (the gateway's): ingest archives and the inbox in `recipes`, drafts and published
# versions in `products` (PUBLISHING_BUCKET has no default in lifecycle; the copy defaults to this),
# builds and their plans in `builds` (BUILDS_BUCKET; unset, they share PUBLISHING_BUCKET under
# builds/, as on DigitalOcean).
# DigitalOcean's edm-* names appear only in the DO_* settings and the copy's sources.
DEFAULT_RECIPES_BUCKET = "recipes"
DEFAULT_PUBLISHING_BUCKET = "products"


def recipes_bucket() -> str:
    return env("RECIPES_BUCKET", DEFAULT_RECIPES_BUCKET)


def private_bucket() -> str:
    return env("PRIVATE_BUCKET", recipes_bucket())


def inbox_root_folder() -> str:
    """The recipes bucket's inbox: files other teams hand over, templated or not. `inbox`
    unless INBOX_ROOT_FOLDER says otherwise."""
    return env("INBOX_ROOT_FOLDER", "inbox")


def inbox_prefix() -> str:
    """The inbox folder as a key prefix: `inbox/`."""
    folder = inbox_root_folder().strip().strip("/")
    return f"{folder}/" if folder else ""


def private_root_folder() -> str:
    """Where edm.private's `<id>/<version>/` folders sit in PRIVATE_BUCKET: the inbox, in the
    recipes bucket (Azure, which has no private bucket), or `datasets` at the root of a bucket
    of their own (DigitalOcean's edm-private)."""
    return inbox_root_folder() if private_bucket() == recipes_bucket() else "datasets"


def recipes_root_folder() -> str:
    """Ingest's datasets/ and raw/ sit under it; `ingest` unless set (set it empty for the
    bucket root)."""
    return env_if_unset("RECIPES_BUCKET_ROOT_FOLDER", "ingest")


### DigitalOcean's archives, read-only
# Each has its own endpoint and keys (DO_S3_*), never the AWS_* ones, and is exempt from
# DCPY_S3_ENDPOINT_DENYLIST, so a process can deny DigitalOcean everywhere else. DigitalOcean's
# layout: datasets/ and raw/ at the root of edm-recipes, private datasets in edm-private/datasets/.
DIGITALOCEAN_ENDPOINT = "https://nyc3.digitaloceanspaces.com"


def _do_s3() -> dict[str, Any]:
    return dict(
        s3_endpoint_url=env("DO_S3_ENDPOINT", DIGITALOCEAN_ENDPOINT),
        s3_access_key_id=require("DO_S3_ACCESS_KEY_ID"),
        s3_secret_access_key=require("DO_S3_SECRET_ACCESS_KEY"),
        s3_denylist_exempt=True,
        read_only=True,
    )


# The stores builds read inputs from -> (DigitalOcean's read-only copy, its factory, kwargs).
DIGITALOCEAN_INPUTS: dict[
    str, tuple[str, Callable[..., Any], Callable[[], dict[str, Any]]]
] = {
    "edm.recipes.datasets": (
        "do.edm.recipes.datasets",
        factories.ingest_datastore,
        lambda: dict(
            bucket=env("DO_RECIPES_BUCKET", "edm-recipes"),
            folder="datasets",
            root_folder="",
        ),
    ),
    "edm.recipes.raw_datasets": (
        "do.edm.recipes.raw_datasets",
        factories.ingest_datastore,
        lambda: dict(
            bucket=env("DO_RECIPES_BUCKET", "edm-recipes"),
            folder="raw",
            root_folder="",
        ),
    ),
    "edm.private": (
        "do.edm.private",
        factories.private_datastore,
        lambda: dict(bucket=env("DO_PRIVATE_BUCKET", "edm-private"), folder="datasets"),
    ),
}


def _register_digitalocean_input(
    conn_type: str,
    factory: Callable[..., Any],
    kwargs: Callable[[], dict[str, Any]],
    origin: str = ORIGIN,
) -> None:
    """A read-only DigitalOcean archive, registered as `conn_type`."""
    connectors.register_factory(
        factory,
        conn_type=conn_type,
        kwargs=lambda: dict(conn_type=conn_type, **kwargs(), **_do_s3()),
        origin=origin,
    )


def use_digitalocean_inputs(origin: str = ORIGIN) -> None:
    """Re-register the stores builds read inputs from (DIGITALOCEAN_INPUTS' keys:
    edm.recipes.datasets, edm.recipes.raw_datasets, edm.private) as DigitalOcean's read-only
    archives, for a process that builds from real inputs but writes nowhere real (the local
    stack, apps/stack). Ingest into them then fails: they refuse writes. Builds, drafts and
    published versions stay where they were."""
    for name, (_, factory, kwargs) in DIGITALOCEAN_INPUTS.items():
        _register_digitalocean_input(name, factory, kwargs, origin)


### Connectors
def _register(
    name: str,
    factory: Callable[..., Any],
    kwargs: Callable[[], dict[str, Any]] | None = None,
):
    connectors.register_factory(factory, conn_type=name, kwargs=kwargs, origin=ORIGIN)


def register_connectors():
    # ingest's archive, in the recipes bucket under RECIPES_BUCKET_ROOT_FOLDER
    _register(
        "edm.recipes.datasets",
        factories.ingest_datastore,
        lambda: dict(
            conn_type="edm.recipes.datasets",
            bucket=recipes_bucket(),
            folder="datasets",
            root_folder=recipes_root_folder(),
        ),
    )
    _register(
        "edm.recipes.raw_datasets",
        factories.ingest_datastore,
        lambda: dict(
            conn_type="edm.recipes.raw_datasets",
            bucket=recipes_bucket(),
            folder="raw",
            root_folder=recipes_root_folder(),
        ),
    )
    # private datasets, handed over by other teams: the recipes bucket's inbox/, or datasets/
    # in a PRIVATE_BUCKET of their own (private_root_folder). Listing its ids lists every
    # inbox folder; reading <id>/<version> is all builds do.
    _register(
        "edm.private",
        factories.private_datastore,
        lambda: dict(
            conn_type="edm.private",
            bucket=private_bucket(),
            folder=private_root_folder(),
        ),
    )
    # Inbox files ingest templates read (`type: inbox`): the template's key is relative to the
    # recipes bucket's inbox, RECIPES_BUCKET/INBOX_ROOT_FOLDER/<key>, so no template names a
    # bucket. Azure: recipes/inbox/<key>; DigitalOcean: edm-recipes/inbox/<key>.
    _register(
        "inbox",
        S3Connector,
        lambda: dict(conn_type="inbox", bucket=recipes_bucket(), prefix=inbox_prefix()),
    )
    # DigitalOcean's archives, read-only: do.edm.recipes.datasets for builds that still pin
    # inputs archived there (`source: do.edm.recipes.datasets` on a recipe input), and its raw/
    # and private counterparts (see DIGITALOCEAN_INPUTS).
    for do_name, factory, kwargs in DIGITALOCEAN_INPUTS.values():
        _register_digitalocean_input(do_name, factory, kwargs)

    # the publishing store (PUBLISHING_BUCKET); builds and plans in BUILDS_BUCKET
    _register("edm.publishing.builds", BuildsConnector.create)
    _register("edm.publishing.drafts", DraftsConnector.create)
    _register("edm.publishing.published", PublishedConnector.create)
    _register("edm.publishing.plan", PlanConnector.create)
    _register("edm.publishing.gis", GisDatasetsConnector.create)

    # approvals of drafts (dcpy.lifecycle.approvals): GIS adds the label `approved` to a draft's
    # QA issue (GDE_APPROVAL_LABEL overrides it). Promote requests a review by dispatching the
    # Create QA Issue workflow at GDE_QA_ISSUE_WORKFLOW_REF (default main; GitHub dispatches
    # only workflows on the default branch). GHP_TOKEN is read when it's used.
    _register(
        "approvals",
        GitHubIssueApprovals,
        lambda: dict(
            conn_type="approvals",
            label=env("GDE_APPROVAL_LABEL", "approved"),
            workflow_ref=env("GDE_QA_ISSUE_WORKFLOW_REF", "main"),
        ),
    )

    # sources
    for name, cls in {
        "bytes": BytesConnector,
        "socrata": SocrataConnector,
        "checkbook_nyc": CheckbookNYCConnector,
        "open_data": OpenDataConnector,
        "arcgis_feature_server": ArcGISFeatureServiceConnector,
        "file_download": WebConnector,
        "api": WebConnector,
        "nycdoc": NYCDOCConnector,
        "doe_lcgms": DOELCGMSConnector,
        "foodbankny": FoodBankNYConnector,
        "myschools_nyc": MySchoolsNYCConnector,
        "usps_locations": USPSLocationsConnector,
        "usfws_wetlands": USFWSWetlandsConnector,
        "local_file": LocalFileConnector,
        "s3": S3Connector,
    }.items():
        _register(name, cls)

    # A product made elsewhere, as BYTES serves it: each dataset's files at its `bytes`
    # destination, `{dataset}/{filename}`: the input of the recipes of products made elsewhere
    # (dcpy.lifecycle.builds.handed_over).
    _register(
        "bytes.products",
        ProductFilesConnector,
        lambda: dict(conn_type="bytes.products", destination="bytes"),
    )

    # SFTP hosts. Unset credentials fail when the connector connects, not when it's built.
    _register(
        "ginger",
        SFTPConnector,
        lambda: dict(
            hostname=env("SFTP_HOST"),
            username=env("SFTP_USER"),
            port=env("SFTP_PORT", "22"),
            private_key_path=env("SFTP_PRIVATE_KEY_PATH"),
        ),
    )
    # DOF's Axway SecureTransport: PLUTO input files (PTS_Propmast.gz, CAMA.zip)
    _register(
        "axway",
        SFTPConnector,
        lambda: dict(
            hostname=env("AXWAY_SFTP_HOST", "securetransport.nyc.gov"),
            username=env("AXWAY_SFTP_USER"),
            port=env("AXWAY_SFTP_PORT", "22"),
            password=env("AXWAY_SFTP_PASSWORD"),
        ),
    )


### Version schemes: how version strings parse, order and bump, tried in this order.
VERSION_SCHEMES: tuple[type[versions.Version], ...] = (
    versions.MajorMinor,
    versions.Date,
    versions.SchoolYear,
    gde_versions.CapitalBudget,
    gde_versions.GeosupportRelease,
)


def register_version_schemes():
    for scheme in VERSION_SCHEMES:
        versions.register_scheme(scheme, origin=ORIGIN)


### Ingest groups: templates ingested together. An orchestrator schedules one ingest per
# template on `cron`; ingest exits early when the source's version is archived already. From the
# GitHub Actions ingest workflows of the same names.
INGEST_GROUPS = [
    IngestGroup(
        name="open_data",
        cron="7 20 * * 6",  # Saturdays, 8:07pm
        templates=[
            "dcp_edesignation_csv",
            "doitt_buildingfootprints",
            "doitt_buildingfootprints_historical",
            "dot_projects_intersections",
            "dot_projects_streets",
            "dpr_forever_wild",
            "dpr_greenthumb",
            "dpr_park_access_zone",
            "dpr_parksproperties",
            "dpr_schoolyard_to_playgrounds",
            "dsny_frequencies",
            "dsny_garages",
            "fdny_firehouses",
            "lpc_historic_districts",
            "lpc_historic_district_areas",
            "lpc_landmarks",
            "lpc_scenic_landmarks",
            "mta_rail_stations",
            "mta_subway_entrances",
            "mta_subway_service_lines",
            "mta_subway_stations",
        ],
    ),
    IngestGroup(
        name="arcgis_feature_server",
        cron="37 20 * * 6",  # Saturdays, 8:37pm
        templates=[
            "dcp_cscl_commonplace",
            "dcp_cscl_complex",
            "dcp_waterfront_access_map_wpaa",
            "dcp_waterfront_access_map_pow",
            "dcp_wrp_recognized_ecological_complexes",
            "dcp_wrp_special_natural_waterfront_areas",
            "nysdec_lands",
            "nysdec_natural_heritage_communities",
            "nysdec_priority_lakes",
            "nysdec_priority_shorelines",
            "nysdec_priority_estuaries",
            "nysdec_priority_streams",
            "nysdec_state_facility_permits",
            "nysdec_tidal_wetlands",
            "nysdec_title_v_facility_permits",
            "nysparks_historicplaces",
            "nysparks_parks",
            "nysshpo_historic_buildings_points",
            "nysshpo_historic_buildings_polygons",
            "nysshpo_archaeological_buffer_areas",
            "usnps_parks",
        ],
    ),
    # No cron: each template takes the quarter's version ({{ version }}), so it's launched by hand.
    IngestGroup(
        name="bytes_quarterly",
        templates=[
            "dcp_atomicpolygons",
            "dcp_boroboundaries",
            "dcp_boroboundaries_wi",
            "dcp_cb2010",
            "dcp_cb2010_wi",
            "dcp_cb2020",
            "dcp_cb2020_wi",
            "dcp_cdboundaries",
            "dcp_cdboundaries_wi",
            "dcp_cdta2020",
            "dcp_congressionaldistricts",
            "dcp_congressionaldistricts_wi",
            "dcp_councildistricts",
            "dcp_councildistricts_wi",
            "dcp_ct2010",
            "dcp_ct2010_wi",
            "dcp_ct2020",
            "dcp_ct2020_wi",
            "dcp_electiondistricts",
            "dcp_electiondistricts_wi",
            "dcp_firecompanies",
            "dcp_healthareas",
            "dcp_healthcenters",
            "dcp_lion",
            "dcp_municipalcourtdistricts",
            "dcp_municipalcourtdistricts_wi",
            "dcp_nta2010",
            "dcp_nta2020",
            "dcp_pad",
            "dcp_policeprecincts",
            "dcp_school_districts",
            "dcp_stateassemblydistricts",
            "dcp_stateassemblydistricts_wi",
            "dcp_statesenatedistricts",
            "dcp_statesenatedistricts_wi",
        ],
    ),
]


def register_ingest_groups():
    for group in INGEST_GROUPS:
        register_group(group)


### Run backend: Dagster (dcpy.gde.dagster), built on each lookup from DAGSTER_URL, so
# registering it reads no env and makes no calls.
def _dagster_backend() -> RunBackend:
    from dcpy.gde.dagster import DagsterClient

    return DagsterClient()


def register_run_backend():
    launch_runs.register_backend(_dagster_backend, origin=ORIGIN)


### Build engines (dcpy.lifecycle.builds.engine): the databases builds load into and export
# from, by the names recipes' input destinations use. Built on each lookup; env read then. And
# each product's Postgres build database, which builds' stages set as BUILD_ENGINE_DB.
def _postgres_engine(*, schema: str, path: Path | None = None) -> Engine:
    from dcpy.utils.postgres import PostgresClient

    return PostgresClient(
        schema=schema,
        server_url=require("BUILD_ENGINE_SERVER"),
        database=require("BUILD_ENGINE_DB"),
    )


def _duckdb_engine(*, schema: str, path: Path | None = None) -> Engine:
    from dcpy.utils.duckdb import DuckDBClient

    if path is None:
        raise ConnectorConfigError("The duckdb engine needs the build's DuckDB file")
    return DuckDBClient(db_path=path, schema=schema)


class _BuildDatabases:
    """Products' build databases, from postgres_schemas.yml (dcpy.gde.postgres_schemas)."""

    def database(self, product: str) -> str | None:
        from dcpy.gde import postgres_schemas

        return postgres_schemas.build_database(product)

    def check_recipe(self, recipe, database: str | None) -> None:
        from dcpy.gde import postgres_schemas

        postgres_schemas.check_recipe_env(recipe, database)


def register_engines():
    build_engine.register_engine(build_engine.POSTGRES, _postgres_engine, origin=ORIGIN)
    build_engine.register_engine(build_engine.DUCKDB, _duckdb_engine, origin=ORIGIN)
    build_engine.register_build_databases(_BuildDatabases())


def register():
    """Everything above. Each piece replaces (or skips) what's registered under its name, so
    calling it again re-registers the same things."""
    register_connectors()
    register_version_schemes()
    register_ingest_groups()
    register_run_backend()
    register_engines()
