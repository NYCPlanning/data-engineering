import os
from pathlib import Path

from dcpy import configuration
from dcpy.connectors import checks
from dcpy.connectors.registry import StorageConnector
from dcpy.utils import s3
from dcpy.utils.logging import logger


class S3Connector(StorageConnector):
    conn_type: str = "s3"
    bucket: str | None = None
    prefix: str | None = None

    def _bucket(self, bucket: str | None = None) -> str:
        if self.bucket and bucket:
            raise Exception(
                f"Connector '{self.conn_type}' is configured for bucket '{self.bucket}', cannot provide bucket '{bucket}' as kwarg"
            )
        elif self.bucket:
            return self.bucket
        elif bucket:
            return bucket
        else:
            raise Exception("No bucket defined")

    def _apply_prefix(self, key: str) -> str:
        return (self.prefix or "") + key

    def _locate(self, key: str, bucket: str | None = None) -> tuple[str, str]:
        """Bucket and key to use, after the prefix."""
        return self._bucket(bucket), self._apply_prefix(key)

    def locate(self, key: str, bucket: str | None = None) -> tuple[str, str]:
        """The bucket and full key `key` resolves to, e.g. to upload where `pull` reads."""
        return self._locate(key, bucket)

    def check(
        self, timeout: float = checks.DEFAULT_TIMEOUT_SECONDS
    ) -> checks.CheckResult:
        """DNS and TCP to the endpoint, then list one key in the bucket (RECIPES_BUCKET when
        this connector has none: templates name their own)."""
        try:
            endpoint = s3.resolve_endpoint()
        except s3.S3ConfigError as e:
            return checks.CheckResult.failed("config", str(e))
        failed, _ = checks.check_tcp(*checks.host_port(endpoint), timeout)
        if failed:
            return failed
        bucket = self.bucket or os.environ.get(
            "RECIPES_BUCKET", configuration._DEFAULT_RECIPES_BUCKET
        )
        prefix = self.prefix or ""

        def list_one() -> str:
            s3.client().list_objects_v2(Bucket=bucket, Prefix=prefix, MaxKeys=1)
            return f"{endpoint}: listed {bucket}/{prefix}"

        return checks.timed(list_one, stage="list")

    def exists(self, key: str, bucket: str | None = None) -> bool:
        return s3.object_exists(*self._locate(key, bucket))

    def get_subfolders(self, prefix: str, bucket: str | None = None) -> list[str]:
        return s3.get_subfolders(*self._locate(prefix, bucket))

    def _push(
        self,
        key: str,
        *,
        filepath: Path,
        bucket: str | None = None,
        metadata: dict | None = None,
        **kwargs,
    ) -> dict:
        bucket, key = self._locate(key, bucket)

        logger.info(f"Pushing {filepath} to {bucket}/{key}")
        s3.upload_file(
            bucket=bucket,
            path=filepath,
            key=key,
            metadata=metadata,
        )
        return {"bucket": bucket, "key": key}

    def pull(
        self,
        key: str,
        destination_path: Path,
        *,
        bucket: str | None = None,
        **kwargs,
    ) -> dict:
        bucket, key = self._locate(key, bucket)
        logger.info(f"Pulling {bucket}/{key}")
        filepath = s3.download_file(bucket=bucket, key=key, path=destination_path)
        return {"path": filepath}

    def push(self, key, **kwargs) -> dict:
        return self._push(key, **kwargs)
