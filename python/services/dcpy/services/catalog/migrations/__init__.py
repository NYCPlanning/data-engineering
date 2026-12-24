"""The catalog's migration set: the `catalog` schema in DCPY_CATALOG_PG_URL's database.
Revisions are in ./versions; see dcpy.services.migrations."""

from pathlib import Path

from dcpy.services.migrations import MigrationSet

MIGRATION_SET = MigrationSet(
    name="catalog",
    schema="catalog",
    versions_dir=Path(__file__).parent / "versions",
    url_env_var="DCPY_CATALOG_PG_URL",
)
