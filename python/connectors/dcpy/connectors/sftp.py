from functools import cached_property
from pathlib import Path
from typing import cast

from pydantic import field_validator

from dcpy.connectors import checks
from dcpy.connectors.registry import StorageConnector
from dcpy.utils.sftp import KNOWN_HOSTS_DEFAULT_PATH, SFTPServer


class SFTPConnector(StorageConnector):
    conn_type: str = "sftp"
    hostname: str | None
    username: str | None
    port: int
    private_key_path: Path | None = None
    password: str | None = None
    known_hosts_path: Path = KNOWN_HOSTS_DEFAULT_PATH

    @field_validator(
        "hostname", "username", "private_key_path", "password", mode="before"
    )
    @classmethod
    def _empty_is_unset(cls, value):
        # Config files fill these from env vars that may be unset, e.g. ${SFTP_HOST:-}
        return None if value == "" else value

    @cached_property
    def _server(self) -> SFTPServer:
        # TODO - this validation should ideally happen when registering configured connectors
        if not all(
            [
                self.hostname,
                self.username,
                self.private_key_path or self.password,
                self.known_hosts_path,
            ]
        ):
            raise Exception(
                f"Connector '{self.conn_type}' is missing required config fields"
            )
        return SFTPServer(
            hostname=cast(str, self.hostname),
            username=cast(str, self.username),
            private_key_path=self.private_key_path,
            password=self.password,
            known_hosts_path=cast(Path, self.known_hosts_path),
            port=self.port,
        )

    def check_urls(self) -> tuple[str, ...]:
        return (f"sftp://{self.hostname}:{self.port}",) if self.hostname else ()

    def check(
        self, timeout: float = checks.DEFAULT_TIMEOUT_SECONDS
    ) -> checks.CheckResult:
        """DNS and TCP to the host, then log in and list the home directory."""
        if not self.hostname:
            return checks.CheckResult.failed("config", "no hostname set")
        failed, addr = checks.check_tcp(self.hostname, self.port, timeout)
        if failed:
            return failed
        try:
            server = self._server.model_copy(update={"connect_timeout": timeout})
        except Exception as e:
            return checks.CheckResult.failed("config", checks.describe_error(e))
        return checks.timed(
            lambda: (
                f"{self.hostname}:{self.port} ({addr}): listed {len(server.list_directory())} entries"
            ),
            stage="sftp",
        )

    def _push(self, key: str, filepath: Path, **kwargs) -> dict:
        self._server.put_file(
            local_file_path=filepath,
            server_file_path=Path(key),
        )
        return {"key": key}

    def push(self, key: str, **kwargs) -> dict:
        return self._push(key, **kwargs)

    def pull(
        self,
        key: str,
        destination_path: Path,
        **kwargs,
    ) -> dict:
        return self._server.get_file(
            server_file_path=Path(key),
            local_file_path=destination_path,
        )

    def exists(self, key: str) -> bool:
        return self._server.object_exists(Path(key))

    def get_subfolders(self, prefix: str) -> list[str]:
        return self._server.get_subfolders(prefix)
