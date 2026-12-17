"""Each buildable product's assets (dcpy.lifecycle.products.buildable), in a group named after
the product:

- `<product>/builds`: partition = build id (`{timestamp}-{version}`)
- `<product>/drafts`: partition = `<version>/<revision>`. Not for a product we don't build
  (dcpy.lifecycle.builds.collect): its builds are published with no draft.
- `<product>/published`: partition = version
- `<product>/<dataset>/<destination>`: one per destination in the product's metadata,
  partitioned like `published` (a distribution is of a published version)

Partitions are dynamic and only ever added: by the jobs as they write, by the mirror sensor for
what was written elsewhere, and by the grid job for versions a cadence expects. Nothing
materializes these assets directly; their materializations are reported.
"""

from dataclasses import dataclass

from dagster import AssetKey, AssetSpec, DynamicPartitionsDefinition
from dcpy.lifecycle import product_metadata, products

BUILDS = "builds"
DRAFTS = "drafts"
PUBLISHED = "published"
KINDS = (BUILDS, DRAFTS, PUBLISHED)

# Partitions definitions are stored by name, apart from asset keys, so renaming a kind's asset
# keeps its partitions. Never change these values: a new name starts with no partitions.
PARTITIONS_DEF_SUFFIXES = {BUILDS: "builds", DRAFTS: "drafts", PUBLISHED: "published"}


def asset_key(product: str, kind: str) -> AssetKey:
    return AssetKey([product, kind])


def destination_key(product: str, dataset: str, destination: str) -> AssetKey:
    return AssetKey([product, dataset, destination])


def partitions_def_name(product: str, kind: str) -> str:
    """Destinations share their product's `published` partitions."""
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


def buildable_products() -> list[str]:
    return sorted(p.name for p in products.buildable())


def collected_products() -> list[str]:
    """Buildable products made elsewhere, whose builds collect and publish with no draft."""
    return sorted(p.name for p in products.collected())


def destinations(product_names: list[str]) -> list[Destination]:
    """Every destination in the products' metadata. Products without metadata have none."""
    org_md = product_metadata.load()
    known = set(org_md.metadata.products)
    paths = org_md.query_product_dataset_destinations(
        product_ids={p for p in product_names if p in known}
    )
    return [Destination(*p.split(".")) for p in sorted(paths)]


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
            group_name=product,
            description=_DESCRIPTIONS[kind].format(p=product),
            tags={"product": product},
        )
        for kind in KINDS
        if not (collected and kind == DRAFTS)
    ]


def destination_spec(d: Destination) -> AssetSpec:
    return AssetSpec(
        key=destination_key(d.product, d.dataset, d.destination),
        partitions_def=partitions_def(d.product, PUBLISHED),
        group_name=d.product,
        description=f"Versions of {d.product}.{d.dataset} distributed to {d.destination}.",
        deps=[asset_key(d.product, PUBLISHED)],
        tags={"product": d.product},
    )
