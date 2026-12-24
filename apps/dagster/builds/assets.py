"""Each buildable product's assets (dcpy.lifecycle.products.buildable). In group
`product_<product>`:

- `<product>/builds`: partition = build id (`{timestamp}-{version}`)
- `<product>/drafts`: partition = `<version>/<revision>`. Not for a product we don't build
  (dcpy.lifecycle.builds.collect): its builds are published with no draft.
- `<product>/published`: partition = version

and in `product_<product>_distribution`, partitioned like `published` (a dataset has its
product's versions):

- `<product>/<dataset>.package`: the dataset's package (the folder distribute reads), one per
  dataset(-variant) the product's recipe packages in its build (its `package` section) and per
  dataset with destinations in the product's metadata. Assets are defined when the code
  loads, so a package folder for anything else (a dataset dropped from the recipe) has none.
  Publish reports the packages published with a version; for a product packaged from BYTES,
  the `package_datasets` job reports them.
- `<product>/<dataset>.<destination>`: the package pushed there, one per destination. Every
  version pushed stays materialized; on Open Data, the `live_version` check (checks.py) says
  whether the one live is the one last pushed.

Partitions are dynamic and only ever added: by the jobs as they write, by the mirror sensor for
what was written elsewhere, and by the grid job for versions a cadence expects. Nothing
materializes these assets directly; their materializations are reported.
"""

from collections.abc import Iterable
from dataclasses import dataclass

from dagster import AssetKey, AssetSpec, DynamicPartitionsDefinition
from dcpy.lifecycle import product_metadata, products

BUILDS = "builds"
DRAFTS = "drafts"
PUBLISHED = "published"
KINDS = (BUILDS, DRAFTS, PUBLISHED)
PACKAGE = "package"

# Partitions definitions are stored by name, apart from asset keys, so renaming a kind's asset
# keeps its partitions. Never change these values: a new name starts with no partitions.
PARTITIONS_DEF_SUFFIXES = {BUILDS: "builds", DRAFTS: "drafts", PUBLISHED: "published"}


def asset_key(product: str, kind: str) -> AssetKey:
    return AssetKey([product, kind])


def package_key(product: str, dataset: str) -> AssetKey:
    return AssetKey([product, f"{dataset}.{PACKAGE}"])


def destination_key(product: str, dataset: str, destination: str) -> AssetKey:
    return AssetKey([product, f"{dataset}.{destination}"])


def packaged_dataset(key: AssetKey) -> tuple[str, str] | None:
    """(product, dataset) of a package asset's key, else None."""
    if len(key.path) != 2 or not key.path[1].endswith(f".{PACKAGE}"):
        return None
    return key.path[0], key.path[1].removesuffix(f".{PACKAGE}")


def product_group(product: str) -> str:
    return f"product_{product}"


def distribution_group(product: str) -> str:
    return f"product_{product}_distribution"


def partitions_def_name(product: str, kind: str) -> str:
    """Packages and destinations share their product's `published` partitions."""
    return f"{product}__{PARTITIONS_DEF_SUFFIXES[kind]}"


def partitions_def(product: str, kind: str) -> DynamicPartitionsDefinition:
    return DynamicPartitionsDefinition(name=partitions_def_name(product, kind))


def draft_partition(version: str, revision: str) -> str:
    return f"{version}/{revision}"


@dataclass(frozen=True)
class Destination:
    product: str
    dataset: str
    destination: str
    type: str


def buildable_products() -> list[str]:
    return sorted(p.name for p in products.buildable())


def collected_products() -> list[str]:
    """Buildable products made elsewhere, whose builds collect and publish with no draft."""
    return sorted(p.name for p in products.collected())


def packaged_in_build(product_names: list[str]) -> list[tuple[str, str]]:
    """(product, dataset) of each dataset(-variant) a product's recipe packages in its build."""
    return sorted(
        (p, d) for p in set(product_names) for d in products.package_datasets(p)
    )


def destinations(product_names: list[str]) -> list[Destination]:
    """Every destination in the products' metadata. Products without metadata have none."""
    org_md = product_metadata.load()
    known = set(org_md.metadata.products)
    found = [
        Destination(p, d["dataset_id"], d["destination_id"], d["destination_type"])
        for p in sorted(set(product_names) & known)
        for d in org_md.product(p).all_destinations()
    ]
    return sorted(found, key=lambda d: (d.product, d.dataset, d.destination))


_DESCRIPTIONS = {
    BUILDS: "Builds of {p}: one partition per build id, `{{timestamp}}-{{version}}`.",
    DRAFTS: "Drafts of {p}: one partition per draft revision, `<version>/<revision>`.",
    PUBLISHED: "Published versions of {p}: one partition per version.",
}


def product_specs(product: str, collected: bool = False) -> list[AssetSpec]:
    """Its builds, drafts and published versions; no drafts for a `collected` product."""
    return [
        AssetSpec(
            key=asset_key(product, kind),
            partitions_def=partitions_def(product, kind),
            group_name=product_group(product),
            description=_DESCRIPTIONS[kind].format(p=product),
            tags={"product": product},
        )
        for kind in KINDS
        if not (collected and kind == DRAFTS)
    ]


# Dagster shows an icon for a kind it knows; Open Data is Socrata.
_DESTINATION_KINDS = {"open_data": "socrata"}


def package_spec(product: str, dataset: str) -> AssetSpec:
    return AssetSpec(
        key=package_key(product, dataset),
        partitions_def=partitions_def(product, PUBLISHED),
        group_name=distribution_group(product),
        description=f"Packages of {product}.{dataset}: one partition per version packaged.",
        deps=[asset_key(product, PUBLISHED)],
        kinds={PACKAGE},
        tags={"product": product, "dataset": dataset},
    )


def destination_spec(d: Destination) -> AssetSpec:
    return AssetSpec(
        key=destination_key(d.product, d.dataset, d.destination),
        partitions_def=partitions_def(d.product, PUBLISHED),
        group_name=distribution_group(d.product),
        description=f"Versions of {d.product}.{d.dataset} distributed to {d.destination} "
        f"({d.type}).",
        deps=[package_key(d.product, d.dataset)],
        kinds={_DESTINATION_KINDS.get(d.type, d.type)},
        tags={"product": d.product, "dataset": d.dataset, "destination": d.destination},
    )


def distribution_specs(
    found: list[Destination], packaged: Iterable[tuple[str, str]] = ()
) -> list[AssetSpec]:
    """A package asset per dataset with destinations and per (product, dataset) `packaged`
    (packaged_in_build), and an asset per destination."""
    datasets = sorted({(d.product, d.dataset) for d in found} | set(packaged))
    return [
        *(package_spec(p, ds) for p, ds in datasets),
        *(destination_spec(d) for d in found),
    ]
