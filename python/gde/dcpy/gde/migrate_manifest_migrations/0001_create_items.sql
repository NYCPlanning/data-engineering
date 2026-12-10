-- The DigitalOcean -> Azure migration's manifest: one row per version folder (or loose file)
-- to copy. Temporary: dropped after the cutover. See dcpy.gde.migrate_manifest.
CREATE TABLE do_azure_migration.items (
    -- migrate_do_to_azure's area: datasets, raw, private, inbox, recipes_inbox, publishing
    area text NOT NULL,
    -- the partition: DigitalOcean product prefix (publishing), else dataset or template id
    key text NOT NULL,
    -- version folder (raw: its timestamp); empty for a loose file
    version text NOT NULL DEFAULT '',
    source_bucket text NOT NULL,
    -- a folder (ends in /) or a file's key
    source_prefix text NOT NULL,
    dest_bucket text NOT NULL,
    dest_prefix text NOT NULL,
    objects integer NOT NULL,
    bytes bigint NOT NULL,
    -- what the source held when planned: a changed one sends a copied row back to pending
    fingerprint text NOT NULL,
    status text NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'copied', 'verified', 'failed')),
    error text,
    planned_at timestamptz NOT NULL DEFAULT now(),
    copied_at timestamptz,
    verified_at timestamptz,
    PRIMARY KEY (area, source_bucket, source_prefix)
);

CREATE INDEX items_key_idx ON do_azure_migration.items (key, status);
