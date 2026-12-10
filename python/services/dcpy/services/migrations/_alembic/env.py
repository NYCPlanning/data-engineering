"""Alembic's env for every migration set: dcpy.services.migrations passes the set and its URL in
config.attributes. Online only; there's no offline (--sql) mode."""

from alembic import context

from dcpy.services import migrations

config = context.config
migration_set = config.attributes["migration_set"]
url = config.attributes["url"]

if context.is_offline_mode():
    raise RuntimeError("Offline (--sql) migrations aren't supported")
if not url:
    raise RuntimeError(f"No database URL for migration set {migration_set.name!r}")


def _migrate(connection) -> None:
    context.configure(
        connection=connection,
        version_table_schema=migration_set.schema,
        # Each revision in its own transaction: a failure keeps the revisions before it.
        transaction_per_migration=True,
    )
    with context.begin_transaction():
        context.run_migrations()


migrations.run(migration_set, url, _migrate)
