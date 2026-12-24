"""Create the stack's buckets and load seed.zip into them, through the S3 gateway.

Each member of the zip is `<bucket>/<key>`. Members are put on every run, so an edited zip takes
effect on the next `up`. Run in the stack's `stack-init` service:

    python apps/stack/seed/seed.py [path/to/seed.zip]
"""

import sys
import zipfile
from pathlib import Path

from dcpy.utils import s3

# Azure's recipes, products and builds, the stand-in for DigitalOcean's recipes
# (do.edm.recipes.datasets, DO_RECIPES_BUCKET), and the stack's own destination.
BUCKETS = ["recipes", "products", "builds", "digitalocean-recipes", "stack-destination"]
SEED_ZIP = Path(__file__).parent / "seed.zip"


def seed(zip_path: Path) -> None:
    client = s3.client()
    existing = s3.list_buckets()
    for bucket in BUCKETS:
        if bucket not in existing:
            client.create_bucket(Bucket=bucket)
        print(f"bucket {bucket} ready")
    with zipfile.ZipFile(zip_path) as zf:
        for member in zf.infolist():
            if member.is_dir():
                continue
            bucket, _, key = member.filename.partition("/")
            if bucket not in BUCKETS:
                sys.exit(f"{member.filename}: {bucket} isn't one of {BUCKETS}")
            client.put_object(Bucket=bucket, Key=key, Body=zf.read(member))
            print(f"seeded {bucket}/{key}")


if __name__ == "__main__":
    seed(Path(sys.argv[1]) if len(sys.argv) > 1 else SEED_ZIP)
