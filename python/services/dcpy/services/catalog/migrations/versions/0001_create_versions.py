"""create catalog.versions

Which versions exist for an asset, per store. See dcpy.services.catalog.

Revision ID: 0001
Revises:
Create Date: 2026-12-10
"""

from alembic import op

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        """
        CREATE TABLE catalog.versions (
            -- what kind of asset: ingest (processed datasets), destination, published
            domain text NOT NULL,
            -- registry name of the connector the asset lives behind, e.g. edm.recipes.datasets
            store text NOT NULL,
            -- dataset or template id
            key text NOT NULL,
            -- never "latest": that's is_latest
            version text NOT NULL,
            -- e.g. s3://edm-recipes/ingest/datasets/dcp_ct2010/26c/
            location text,
            file_types text [],
            archived_at timestamptz,
            is_latest boolean NOT NULL DEFAULT false,
            -- domain-specific extras: for ingest, the dataset name, source url, ...
            details jsonb NOT NULL DEFAULT '{}',
            first_seen_at timestamptz NOT NULL DEFAULT now(),
            refreshed_at timestamptz NOT NULL DEFAULT now(),
            PRIMARY KEY (domain, store, key, version)
        )
        """
    )
    op.execute("CREATE INDEX versions_domain_key_idx ON catalog.versions (domain, key)")
    # Destination and published rows are looked up by the product, dataset and destination
    # they're for, which sit in details.
    op.execute(
        """
        CREATE INDEX versions_details_destination_idx ON catalog.versions (
            (details ->> 'product'), (details ->> 'dataset'), (details ->> 'destination_id')
        )
        """
    )


def downgrade() -> None:
    op.execute("DROP TABLE catalog.versions")
