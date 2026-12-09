import os

RECIPES_BUCKET = "test-recipes"
PUBLISHING_BUCKET = "edm-publishing"
os.environ["RECIPES_BUCKET"] = RECIPES_BUCKET
os.environ["PUBLISHING_BUCKET"] = PUBLISHING_BUCKET

# Some dcpy modules read these at import time (gdal config, github client); provide harmless
# defaults (setdefault so real values, when present, win) so importing app modules doesn't crash.
os.environ.setdefault("AWS_S3_ENDPOINT", "https://example.com")
os.environ.setdefault("AWS_ACCESS_KEY_ID", "test")
os.environ.setdefault("AWS_SECRET_ACCESS_KEY", "test")
os.environ.setdefault("GHP_TOKEN", "test")


from pathlib import Path  # noqa: E402

import pytest  # noqa: E402

from dcpy.connectors.hybrid_pathed_storage import (  # noqa: E402
    PathedStorageConnector,
    StorageType,
)
from dcpy.lifecycle import connector_registry  # noqa: E402
from dcpy.lifecycle.stores import connectors  # noqa: E402
from dcpy.lifecycle.stores.models import LAYOUT, PublishKey  # noqa: E402

RESOURCES = Path(__file__).parent / "resources"


@pytest.fixture
def published_store(tmp_path):
    """A published store on local disk, registered as `edm.publishing.published`. Returns
    `seed(key, {path in the release: resource file})`, which copies files into a release."""
    root = tmp_path / "published"
    root.mkdir()

    def seed(key: PublishKey, files: dict[str, str]):
        for filepath, resource in files.items():
            target = root / LAYOUT.files_path(key) / filepath
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes((RESOURCES / resource).read_bytes())

    connector_registry.connectors.register(
        connectors.create_published_connector(
            PathedStorageConnector.from_storage_kwargs(
                conn_type="local_published",
                storage_backend=StorageType.LOCAL,
                local_dir=root,
            )
        ),
        conn_type="edm.publishing.published",
    )
    yield seed
    connector_registry.reload()
