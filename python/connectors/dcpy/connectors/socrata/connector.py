from pathlib import Path

from dcpy.connectors.registry import Connector
from dcpy.connectors.socrata import extract
from dcpy.connectors.socrata.configuration import Org, ValidFormat, server_url


class SocrataConnector(Connector):
    conn_type: str = "socrata"
    CHECK_URLS = tuple(
        f"https://{server_url(org)}/api/catalog/v1?limit=1" for org in Org
    )

    def push(self, key: str, **kwargs) -> dict:
        raise NotImplementedError()

    def _pull(
        self,
        key: str,
        destination_path: Path,
        *,
        org: Org,
        format: ValidFormat,
        where: str | None = None,
        download_from: extract.DownloadFrom = "export",
        **kwargs,
    ) -> dict:
        extension = "shp.zip" if format == "shapefile" else format
        filepath = destination_path / f"{key}.{extension}"
        extract.download(
            org=org,
            uid=key,
            format=format,
            path=filepath,
            where=where,
            download_from=download_from,
        )
        return {"path": filepath}

    def pull(self, key: str, destination_path: Path, **kwargs) -> dict:
        return self._pull(key, destination_path, **kwargs)

    def get_date_last_updated(
        self,
        key: str,
        *,
        org: Org,
        **kwargs,
    ) -> str:
        return extract.get_version(org=org, uid=key)

    def get_latest_version(self, key: str, **kwargs) -> str:
        return self.get_date_last_updated(key, **kwargs)
