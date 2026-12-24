"""Products we don't build: made by another team (e.g. MIH areas, drawn by GIS), handed over to
us, and published as they are. Their recipe says `collect: true` and nothing else
(dcpy.lifecycle.products.Product.collected).

Their build has one stage: it collects the files into the build's `build/` folder, with its
build_metadata.json, and is then published straight away, with no draft and no review. The
handover is the approval: collect records it in the build's metadata, and publishing carries it
to the published version.

Where the files come from (`source`):
- `inbox`: the product's upload to the inbox (DCPY_INBOX_CONNECTOR, by default `inbox`, the
  recipes bucket's inbox), `published/{product}/{version}/`, copied as it is. Uploads are laid
  out as below, `{dataset}/{filename}`. The approval is the upload: where it is, its newest
  file's time, and who uploaded it when its files say (`uploader` object metadata).
- a destination id in product metadata (e.g. `bytes`): each dataset's files at that
  destination, pulled through its connector to `{dataset}/{filename}`, the filename product
  metadata gives the file (taken out of a zip when the destination serves it in one, see
  dcpy.lifecycle.destination_files). For products whose makers release them there before they
  upload to us. The approval names the destination.

    build_id = collect.collect("mandatory_inclusionary_housing", "20260930", source="bytes")
    collect.publish("mandatory_inclusionary_housing", build_id)
"""

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from dcpy.configuration import PRODUCTS_DIR
from dcpy.lifecycle import config, product_versions
from dcpy.lifecycle.approvals import Approval
from dcpy.lifecycle.stores.models import PublishKey, make_build_id
from dcpy.utils.logging import logger

INBOX = "inbox"
# The inbox folder uploads of published versions go in: `published/{product}/{version}/`.
INBOX_FOLDER = "published"


@dataclass(frozen=True)
class Upload:
    """One version of a product, uploaded to the inbox."""

    product: str
    version: str
    location: str  # `s3://{bucket}/{prefix}/`
    time: datetime  # its newest file's
    files: int


def _inbox():
    from dcpy.connectors.s3 import S3Connector
    from dcpy.lifecycle.connector_registry import connectors

    name = config.connector_name("builds", "default_inbox_connector")
    conn = connectors[name]
    if not isinstance(conn, S3Connector):
        raise TypeError(f"Connector {name!r} is a {type(conn).__name__}, not S3")
    return conn


def _upload_prefix(product: str = "", version: str = "") -> str:
    return "/".join(p for p in (INBOX_FOLDER, product, version) if p) + "/"


def uploads(products: Iterable[str] | None = None) -> list[Upload]:
    """Every upload in the inbox, of `products` or of any product, in one listing."""
    from dcpy.utils import s3

    wanted = set(products) if products is not None else None
    bucket, prefix = _inbox().locate(_upload_prefix())
    found: dict[tuple[str, str], list[dict]] = {}
    for obj in s3.list_objects(bucket, prefix):
        parts = obj["Key"].removeprefix(prefix).split("/")
        if len(parts) < 3 or not parts[-1]:
            continue  # a file beside the version folders, or a folder marker
        product, version = parts[0], parts[1]
        if wanted is None or product in wanted:
            found.setdefault((product, version), []).append(obj)
    return [
        Upload(
            product=product,
            version=version,
            location=f"s3://{bucket}/{prefix}{product}/{version}/",
            time=max(o["LastModified"] for o in objs),
            files=len(objs),
        )
        for (product, version), objs in sorted(found.items())
    ]


def _collect_inbox(product: str, version: str, out: Path) -> Approval:
    """The upload's files into `out`, as they're laid out. Returns the upload as an approval."""
    from dcpy.utils import s3

    bucket, prefix = _inbox().locate(_upload_prefix(product, version))
    objs = [o for o in s3.list_objects(bucket, prefix) if not o["Key"].endswith("/")]
    if not objs:
        raise FileNotFoundError(
            f"Nothing uploaded for {product} {version}: s3://{bucket}/{prefix} is empty"
        )
    uploaders = set()
    for obj in objs:
        path = out / obj["Key"].removeprefix(prefix)
        s3.download_file(bucket, obj["Key"], path)
        if uploader := s3.get_metadata(bucket, obj["Key"]).custom.get("uploader"):
            uploaders.add(uploader)
    logger.info(f"Collected {len(objs)} file(s) from s3://{bucket}/{prefix}")
    return Approval(
        product=product,
        version=version,
        approver=", ".join(sorted(uploaders)) or "unknown",
        time=max(o["LastModified"] for o in objs),
        link=f"s3://{bucket}/{prefix}",
    )


def _collect_destination(
    product: str, version: str, source: str, out: Path
) -> Approval:
    """Each dataset's files at destination `source` into `out/{dataset}/{filename}`. Returns
    the release there as an approval."""
    from dcpy.connectors.registry import VersionedConnector
    from dcpy.lifecycle import destination_files, product_metadata
    from dcpy.lifecycle.connector_registry import connectors

    product_md = product_metadata.load().product(product)
    pulled = 0
    for dataset_id in product_md.metadata.datasets:
        dataset = product_md.dataset(dataset_id)
        destinations = [d for d in dataset.destinations if d.id == source]
        if not destinations:
            logger.info(f"{product}.{dataset_id} has no destination {source}")
            continue
        destination = destinations[0]
        conn = connectors[destination.type]
        if not isinstance(conn, VersionedConnector):
            raise TypeError(f"{destination.type} isn't versioned: can't pull {version}")
        with destination_files.Pulled() as served:
            for f in destination.files:
                filename = dataset.get_file_and_overrides(f.id).file.filename
                path = out / dataset_id / filename
                path.parent.mkdir(parents=True, exist_ok=True)
                args = destination_files.connector_args(f)
                key = f.custom.get(destination_files.KEY, f"{product}.{dataset_id}")

                def pull(to: Path, key=key, args=args) -> Path:
                    return conn.pull_versioned(
                        key=key, version=version, destination_path=to, **args
                    )["path"]

                if destination_files.is_contained(f):
                    destination_files.extract(f, served.get(key, args, pull), path)
                else:
                    pull(path)
                pulled += 1
    if not pulled:
        raise ValueError(f"No dataset of {product} has files at destination {source}")
    logger.info(f"Collected {pulled} file(s) from {source}")
    return Approval(
        product=product,
        version=version,
        approver=source,
        time=datetime.now(timezone.utc),
    )


def collect(
    product: str,
    version: str,
    source: str = INBOX,
    products_dir: Path = PRODUCTS_DIR,
) -> str:
    """Collect one version of a product we don't build into a new build (its `build/` stage,
    through the builds connector). Returns the build id. Fails for a version that's already
    published: published versions are immutable."""
    from dcpy.lifecycle import products
    from dcpy.lifecycle.builds import metadata, plan
    from dcpy.lifecycle.builds.artifacts import published
    from dcpy.lifecycle.builds.artifacts.builds import set_metadata_field
    from dcpy.lifecycle.builds.connector import get_builds_default_connector

    recipe_path = products_dir / product / products.RECIPE_FILE
    if not (recipe_path.is_file() and products.is_collected(recipe_path)):
        raise ValueError(
            f"{product} isn't collected: {recipe_path} should say `collect: true`"
        )
    product_versions.validate_version(product, version)
    if version in published.get_versions(product):
        raise ValueError(f"{product} {version} is already published")

    recipe = plan.recipe_from_yaml(recipe_path, version=version)
    recipe.version = version
    recipe.build_name = make_build_id(version)
    with TemporaryDirectory() as tmp:
        out = Path(tmp) / "build"
        out.mkdir()
        if source == INBOX:
            approval = _collect_inbox(product, version, out)
        else:
            approval = _collect_destination(product, version, source, out)
        metadata.write_build_metadata(recipe, out)
        set_metadata_field(
            out / published.BUILD_METADATA_FILE,
            "approval",
            approval.model_dump(mode="json"),
        )
        get_builds_default_connector().push_versioned(
            key=product,
            version=recipe.build_name,
            build_path=out,
            connector_args={},
            stage="build",
        )
    logger.info(f"Collected {product} {version} into build {recipe.build_name}")
    return recipe.build_name


def publish(product: str, build_id: str) -> PublishKey:
    """Publish a collected build, with no draft: its approval is the handover collect recorded."""
    from dcpy.lifecycle import destination_versions, events
    from dcpy.lifecycle.builds.artifacts import published

    key = published.publish_build(product, build_id)
    events.emit(
        events.VersionPublished(
            store=destination_versions.published_store(),
            product=product,
            version=key.version,
        )
    )
    return key
