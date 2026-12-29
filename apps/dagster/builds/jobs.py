"""The product jobs. Each one's config is a single field, `request`, holding dcpy's launch request
as JSON (dcpy.lifecycle.launch), validated in the job's first op:

    ops:
      build_request:
        config:
          request: {product: template}

- `build` (BuildRequest): one op per stage, each one dcpy.lifecycle.builds.run call: plan, load,
  transform (dbt runs here), package, qa. Each stage pushes its own output to the builds store
  (`{product}/{build id}/{stage}/`) and returns a receipt naming that location; ops pass the
  receipts on, and the next stage pulls the location it reads (free on the runner: the builds
  connector caches what it pushed). qa, the last, reports the build as a partition of
  `<product>/builds` from the receipts. Re-executing from a failed op picks up from the stages
  before it.
  The first op, `build_request`, takes the request and sends it down one of two branches: plan
  → load → transform, or, for a request with `from_build`, the `from_build` op, which writes a
  new build's plan/ and build/ from that earlier build's (run.from_build) with the current
  recipe's package section. The branch not taken is skipped (an optional output that isn't
  yielded), and package and qa take the build from whichever ran (a fan-in of the two). A build
  from a build is a new build id of the same version, its build_metadata.json naming the build
  it's from.
  The product's build database (BUILD_ENGINE_DB) is lifecycle's business: its stages set it for
  the commands they run (dcpy.lifecycle.builds.engine.build_databases; DCP's from
  dcpy/gde/postgres_schemas.yml), and plan fails a Postgres product that isn't listed, or a
  recipe that sets BUILD_ENGINE_DB itself.
- `promote` (PromoteRequest): an uploaded build to a new draft revision, reported as a
  partition of `<product>/drafts`, then (unless `request_review` is off) a review of it
  requested from the approvals source, in its own op.
- `publish` (PublishRequest): a draft to its published version (every stage folder, the
  build's packages among them), reported as a partition of `<product>/published`, with the
  approval dcpy recorded, and each package published with it (each `published/package/{dataset}/`
  folder) as a partition (the version) of `<product>/<dataset>.package`. The auto_distribute sensor distributes what it reports.
- `package_datasets` (PackageRequest): the stopgap for products packaged from BYTES: writes a
  version's dataset packages to the published store's `packages/`, assembled from a source in
  product metadata. Refuses a dataset the version was published with. Each package written is
  reported as a partition (the version) of `<product>/<dataset>.package`; one already there
  with the same files isn't. The auto_distribute sensor distributes what it reports.
- `distribute` (DistributeRequest): pushes a version's dataset packages
  (dcpy.lifecycle.stores.packages.package_key: the published package, or the one made from
  BYTES) to the product metadata's destinations, each push leaving a distribution receipt;
  each one that succeeds is reported as a partition (the version) of
  `<product>/<dataset>.<destination>`, with its receipt.
- `collect` (CollectRequest): a product we don't build (dcpy.lifecycle.builds.collect). One op
  collects the upload (or its files at a destination, e.g. BYTES) into a build, reported as a
  partition of `<product>/builds`; the next publishes that build with no draft, reported as a
  partition of `<product>/published`, the upload as its approval.
- `published_grid`: adds each product's grid (dcpy.lifecycle.product_versions.grid) as
  partitions of `<product>/published`.

Every op runs in its run's own lifecycle data dir (run_data.use_run_dir), deleted once the run
is over. Runs are tagged with their product (launchers set `product`); dagster.yaml runs one at a time
per product.
"""

import os
from typing import Callable

from run_data import log_disk_on_failure, log_disk_on_success, use_run_dir

from dagster import (
    Failure,
    Field,
    OpExecutionContext,
    Out,
    Output,
    Permissive,
    job,
    op,
)
from dcpy.lifecycle.launch import (
    BuildRequest,
    CollectRequest,
    DistributeRequest,
    PackageRequest,
    PromoteRequest,
    PublishRequest,
)

from . import reporting

REQUEST_CONFIG = {
    "request": Field(
        Permissive(),
        description="The dcpy.lifecycle.launch request, as JSON "
        "(`dcpy lifecycle launch schema <job>`)",
    )
}

# job name -> (the op taking the request, the request model)
FIRST_OPS = {
    "build": ("build_request", BuildRequest),
    "promote": ("promote_build", PromoteRequest),
    "publish": ("publish_draft", PublishRequest),
    "package_datasets": ("package_version", PackageRequest),
    "distribute": ("distribute_version", DistributeRequest),
    "collect": ("collect_files", CollectRequest),
}


def run_config(job_name: str, request) -> dict:
    """A job's run config for a launch request."""
    op_name, _ = FIRST_OPS[job_name]
    return {"ops": {op_name: {"config": {"request": request.model_dump()}}}}


def _request(context: OpExecutionContext, model):
    request = model.model_validate(context.op_config["request"])
    context.log.info(f"Request: {request.model_dump_json()}")
    return request


### build
# Each op is one dcpy.lifecycle.builds.run call. Ops pass the receipts the stages return (as
# JSON), each naming the location its stage wrote; the next op hands that location on.
@op(
    name="build_request",
    config_schema=REQUEST_CONFIG,
    out={
        "plan": Out(dict, is_required=False),
        "from_build": Out(dict, is_required=False),
    },
)
def build_request_op(context: OpExecutionContext):
    """The request, validated, down the branch it takes: `plan` (plan, load, transform), or
    `from_build` for a build from an earlier build's output. The other branch is skipped."""
    request = _request(context, BuildRequest)
    branch = "from_build" if request.from_build else "plan"
    yield Output(request.model_dump(mode="json"), branch)


@op(name="plan", out=Out(dict))
def plan_op(context: OpExecutionContext, request: dict) -> dict:
    use_run_dir(context)
    from dcpy.lifecycle.builds import run
    from dcpy.lifecycle.launch import CONFIG_TAG

    planned = run.plan(BuildRequest.model_validate(request))
    context.log.info(f"Build id {planned.build_id}, plan {planned.location}")
    context.log.info(f"Build database: {planned.database or 'none (not on Postgres)'}")
    if planned.config:
        # Launchers tag it up front; this covers runs started some other way.
        context.log.info(f"Non-default build config: {planned.config}")
        context.instance.add_run_tags(context.run_id, dict([CONFIG_TAG]))
    context.add_output_metadata(
        {
            "build_id": planned.build_id,
            "version": planned.version,
            "schema": planned.schema_name,
            "database": planned.database or "",
            "config": planned.config,
            "plan": str(planned.location),
        }
    )
    return planned.model_dump(mode="json")


@op(name="load", out=Out(dict))
def load_op(context: OpExecutionContext, planned: dict) -> dict:
    use_run_dir(context)
    from dcpy.lifecycle.builds import run

    loaded = run.load(run.Planned.model_validate(planned).location)
    context.add_output_metadata(
        {
            "datasets": len(loaded.result.datasets),
            "engine": loaded.engine,
            "schema": loaded.schema_name,
        }
    )
    return loaded.model_dump(mode="json")


@op(name="transform", out=Out(dict))
def transform_op(context: OpExecutionContext, planned: dict, loaded: dict) -> dict:
    """The recipe's build commands (dbt among them), the export and the build metadata."""
    use_run_dir(context)
    from dcpy.lifecycle.builds import run

    built = run.transform(
        run.Planned.model_validate(planned).location, run.Loaded.model_validate(loaded)
    )
    context.add_output_metadata({"build": str(built.location)})
    return built.model_dump(mode="json")


@op(name="from_build", out=Out(dict))
def from_build_op(context: OpExecutionContext, request: dict) -> dict:
    """A new build from an earlier build's output (run.from_build), in place of plan, load
    and transform."""
    use_run_dir(context)
    from dcpy.lifecycle.builds import run

    built = run.from_build(BuildRequest.model_validate(request))
    context.log.info(
        f"Build id {built.location.build_id}, from build {built.from_build}: "
        f"{built.location}"
    )
    context.add_output_metadata(
        {
            "build_id": built.location.build_id,
            "version": built.metadata.version,
            "from_build": built.from_build or "",
            "build": str(built.location),
        }
    )
    return built.model_dump(mode="json")


def _built(builds: list[dict]):
    """The build from whichever branch ran: transform's, or from_build's."""
    from dcpy.lifecycle.builds import run

    [built] = builds
    return run.Built.model_validate(built)


@op(name="package", out=Out(dict))
def package_op(context: OpExecutionContext, builds: list[dict]) -> dict:
    """The package stage, on the build output from whichever branch ran."""
    use_run_dir(context)
    from dcpy.lifecycle.builds import run

    packaged = run.package(_built(builds).location)
    context.add_output_metadata(
        {
            "package": str(packaged.location),
            "datasets": sorted(packaged.datasets),
            **({"note": packaged.note} if packaged.note else {}),
        }
    )
    return packaged.model_dump(mode="json")


@op(name="qa")
def qa_op(context: OpExecutionContext, builds: list[dict], packaged: dict) -> None:
    """The QA stage, then the build reported as a partition of `<product>/builds`, from the
    stages' receipts."""
    use_run_dir(context)
    from dcpy.lifecycle.builds import run

    built = _built(builds)
    package = run.Packaged.model_validate(packaged)
    qaed = run.qa(built.location, package.location)
    if qaed.note:
        context.log.info(qaed.note)
    location = built.location
    stages = ["build", "plan"] + [
        o.stage for o in (package.location, qaed.location) if not o.empty
    ]
    nodes = built.metadata.dbt_nodes or []
    reporting.report(
        context,
        [
            reporting.build(
                location.product,
                location.build_id,
                version=built.metadata.version,
                stages=sorted(stages),
                path=location.key,
                dbt_nodes=len(nodes),
                dbt_failed=[n.unique_id for n in nodes if n.status not in _DBT_OK],
                dbt_seconds=round(sum(n.seconds or 0 for n in nodes), 1),
                # a build from another build's output: which
                **({"from_build": built.from_build} if built.from_build else {}),
            )
        ],
    )


_DBT_OK = {"success", "pass", "skipped", "warn"}


@job(
    name="build",
    hooks={log_disk_on_success, log_disk_on_failure},
    description="Build one product (dcpy.lifecycle.launch.BuildRequest in build_request's "
    "config): plan, load, transform, package, qa, each pushing its output to the builds "
    "store. With from_build: from_build (an earlier build's output), package, qa.",
)
def build_job():
    request = build_request_op()
    planned = plan_op(request.plan)
    transformed = transform_op(planned, load_op(planned))
    builds = [transformed, from_build_op(request.from_build)]
    qa_op(builds, package_op(builds))


### promote
@op(name="promote_build", config_schema=REQUEST_CONFIG, out=Out(dict))
def promote_op(context: OpExecutionContext) -> dict:
    use_run_dir(context)
    from dcpy.lifecycle import approvals
    from dcpy.lifecycle.builds import run

    request = _request(context, PromoteRequest)
    if request.request_review:
        # before copying anything, so a source missing its token fails a promote outright
        approvals.check_review_requests()
    draft = run.promote(request.product, request.build_id, request.summary)
    context.log.info(f"Promoted to {draft}")
    reporting.report(
        context,
        [
            reporting.draft(
                request.product,
                draft.version,
                draft.revision,
                build_id=request.build_id,
                path=draft.path,
            )
        ],
    )
    return {
        "product": draft.product,
        "version": draft.version,
        "revision": draft.revision,
        "build_id": request.build_id,
        "request_review": request.request_review,
    }


def _run_link(context: OpExecutionContext) -> str | None:
    """This run in the Dagster UI, when DAGSTER_PUBLIC_URL says where that is."""
    url = os.environ.get("DAGSTER_PUBLIC_URL")
    return f"{url.rstrip('/')}/runs/{context.run_id}" if url else None


@op(name="request_review")
def request_review_op(context: OpExecutionContext, promoted: dict) -> None:
    """Asks the approvals source for a review of the new draft (dcpy.lifecycle.approvals). Its
    own op, so a failed request re-executes without promoting again."""
    use_run_dir(context)
    from dcpy.lifecycle.builds import run
    from dcpy.lifecycle.stores.models import DraftKey

    draft = DraftKey(promoted["product"], promoted["version"], promoted["revision"])
    if not promoted["request_review"]:
        context.log.info(f"No review requested for {draft} (request_review is off)")
        return
    try:
        where = run.request_review(
            draft, build_id=promoted["build_id"], link=_run_link(context)
        )
    except Exception as e:
        raise Failure(
            f"{draft.product} {draft.version}/{draft.revision} was promoted, but its review "
            f"wasn't requested: {e}. Re-execute this op to request it."
        ) from e
    context.log.info(f"Review of {draft} requested: {where or 'nothing to request'}")


@job(
    name="promote",
    description="Promote an uploaded build to a draft and request its review "
    "(dcpy.lifecycle.launch.PromoteRequest).",
)
def promote_job():
    request_review_op(promote_op())


### publish
def _approval_metadata(approval) -> dict:
    """A published version's approval, as metadata on its partition."""
    if not approval:
        return {"approver": "none"}
    return {
        "approver": approval.approver,
        "approved_at": approval.time.isoformat(),
        "approval_link": approval.link or "",
    }


@op(name="publish_draft", config_schema=REQUEST_CONFIG)
def publish_op(context: OpExecutionContext) -> None:
    use_run_dir(context)
    from dcpy.lifecycle.builds import run
    from dcpy.lifecycle.builds.artifacts import published
    from dcpy.lifecycle.stores import packages

    request = _request(context, PublishRequest)
    key = run.publish(
        request.product,
        request.version,
        draft_revision_num=request.draft_revision_num,
        is_patch=request.is_patch,
    )
    md = published.get_metadata(request.product, key.version)
    context.log.info(f"Published {key}")
    # The packages the build made, published with the version: the auto_distribute sensor
    # distributes what this reports.
    found = packages.published_packages(request.product, key.version)
    for dataset, path in sorted(found.items()):
        context.log.info(f"Package of {request.product}.{dataset}: {path}")
    reporting.report(
        context,
        [
            reporting.published(
                request.product,
                key.version,
                path=key.path,
                draft_revision=md.draft_revision_name or "",
                build_id=md.build_id or "",
                **_approval_metadata(md.approval),
            ),
            *(
                reporting.packaged(request.product, dataset, key.version, package=path)
                for dataset, path in sorted(found.items())
            ),
        ],
    )


@job(
    name="publish",
    description="Publish a draft (dcpy.lifecycle.launch.PublishRequest).",
)
def publish_job():
    publish_op()


### package
@op(name="package_version", config_schema=REQUEST_CONFIG)
def package_datasets_op(context: OpExecutionContext) -> None:
    use_run_dir(context)
    from dcpy.lifecycle.package import dataset_packages

    request = _request(context, PackageRequest)
    results = dataset_packages.run_request(request)
    for r in results:
        context.log.info(
            f"{r.product}.{r.dataset} {r.version}: {r.result_summary} {r.key}"
        )
    reporting.report(
        context,
        [
            reporting.packaged(
                r.product,
                r.dataset,
                r.version,
                package=r.key or "",
                package_source=r.source_id,
            )
            for r in results
            if r.success and r.written
        ],
    )
    failed = [r for r in results if not r.success]
    for r in failed:
        context.log.error(
            f"{r.product}.{r.dataset}: {r.result_summary}\n{r.result_details}"
        )
    if failed:
        raise Failure(f"{len(failed)} of {len(results)} package(s) failed; see the log")


@job(
    name="package_datasets",
    description="Package a product version's datasets (dcpy.lifecycle.launch.PackageRequest).",
)
def package_job():
    package_datasets_op()


### collect
@op(name="collect_files", config_schema=REQUEST_CONFIG, out=Out(dict))
def collect_op(context: OpExecutionContext) -> dict:
    use_run_dir(context)
    from dcpy.lifecycle.builds import collect
    from dcpy.lifecycle.builds.artifacts import builds as build_artifacts

    request = _request(context, CollectRequest)
    build_id = collect.collect(request.product, request.version, request.source)
    context.log.info(f"Collected into build {build_id}")
    reporting.report(
        context,
        [
            reporting.build(
                request.product,
                build_id,
                version=request.version,
                source=request.source,
                stages=["build"],
                path=build_artifacts.build_path(request.product, build_id),
            )
        ],
    )
    return {"product": request.product, "build_id": build_id}


@op(name="publish_build")
def publish_build_op(context: OpExecutionContext, collected: dict) -> None:
    """Its own op, so a failed publish re-executes without collecting again."""
    use_run_dir(context)
    from dcpy.lifecycle.builds import collect
    from dcpy.lifecycle.builds.artifacts import published

    product, build_id = collected["product"], collected["build_id"]
    key = collect.publish(product, build_id)
    approval = published.get_metadata(product, key.version).approval
    context.log.info(f"Published {key}")
    reporting.report(
        context,
        [
            reporting.published(
                product,
                key.version,
                path=key.path,
                build_id=build_id,
                **_approval_metadata(approval),
            )
        ],
    )


@job(
    name="collect",
    description="Collect a product we don't build into a build and publish it, with no "
    "draft (dcpy.lifecycle.launch.CollectRequest).",
)
def collect_job():
    publish_build_op(collect_op())


### distribute
# Concurrency pool of distribute: dagster.yaml runs one at a time.
DISTRIBUTE_POOL = "distribute"


@op(name="distribute_version", config_schema=REQUEST_CONFIG, pool=DISTRIBUTE_POOL)
def distribute_op(context: OpExecutionContext) -> None:
    use_run_dir(context)
    from dcpy.lifecycle.distribute import requests

    request = _request(context, DistributeRequest)
    results = requests.run_request(request)
    ok = [r for r in results if r.success and not request.dry_run]
    reporting.report(
        context,
        [
            reporting.distributed(
                r.product,
                r.dataset,
                r.destination_id,
                r.version,
                receipt=r.receipt or "",
                summary=r.result_summary or "",
            )
            for r in ok
        ],
    )
    failed = [r for r in results if not r.success]
    for r in failed:
        context.log.error(
            f"{r.product}.{r.dataset}.{r.destination_id}: {r.result_summary}\n"
            f"{r.result_details}"
        )
    if failed:
        raise Failure(
            f"{len(failed)} of {len(results)} destination(s) failed; see the log"
        )


@job(
    name="distribute",
    description="Distribute a product's version (dcpy.lifecycle.launch.DistributeRequest).",
)
def distribute_job():
    distribute_op()


### the grid
def grid_keys(
    product_names: list[str], log: Callable[[str], None] = lambda _: None
) -> dict[str, set[str]]:
    """{published partitions def: each product's grid}: its versions from the first published
    one through today's, plus its cadence's `ahead` (dcpy.lifecycle.product_versions.grid).
    Products without a version scheme, a published version, or a successor rule have none."""
    from dcpy.lifecycle import product_versions
    from dcpy.lifecycle.builds.artifacts import listing

    from . import assets

    declared = product_versions.declared()
    keys: dict[str, set[str]] = {}
    for product in product_names:
        versioning = declared.get(product)
        if versioning is None or not versioning.declared:
            continue
        try:
            grid = versioning.grid(listing.list_published(product))
        except ValueError as e:
            log(f"{product}: no grid: {e}")
            continue
        if grid:
            log(f"{product}: {len(grid)} versions, {grid[0]} .. {grid[-1]}")
            keys[assets.partitions_def_name(product, assets.PUBLISHED)] = set(grid)
    return keys


@op(name="add_grid_partitions")
def grid_op(context: OpExecutionContext) -> None:
    from . import assets

    keys = grid_keys(assets.buildable_products(), context.log.info)
    requests = reporting.partition_requests(context.instance, keys)
    for r in requests:
        context.log.info(f"{r.partitions_def_name}: adding {list(r.partition_keys)}")
        context.instance.add_dynamic_partitions(
            r.partitions_def_name, list(r.partition_keys)
        )
    context.log.info(
        f"{len(keys)} product(s) with a grid; {len(requests)} had versions to add"
    )


@job(
    name="published_grid",
    description="Add each product's grid (its versions from the first published one through "
    "today's, plus its cadence's `ahead`) as partitions of <product>/published. Only adds.",
)
def published_grid_job():
    grid_op()
