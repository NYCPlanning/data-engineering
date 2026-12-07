"""Ingest groups: templates ingested together on a schedule, from `ingest_groups:` in DCPY_CONFIG.

```yaml
ingest_groups:
  open_data:
    cron: "7 20 * * 6"        # optional: without one, the group is only launched by hand
    timezone: America/New_York
    templates: [dpr_parksproperties, lpc_landmarks]
```

A scheduler launches one ingest per template (an IngestRequest with push) and relies on ingest
exiting early when the source's version is already archived. A later file's group replaces an
earlier one of the same name."""

from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from dcpy.connectors.registry import (
    ConnectorConfigError,
    config_paths_from_env,
    read_config_section,
    register_config_section,
)
from dcpy.lifecycle.launch import IngestRequest

INGEST_GROUPS_SECTION = "ingest_groups"
register_config_section(INGEST_GROUPS_SECTION)


class IngestGroup(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str
    templates: list[str] = Field(min_length=1)
    cron: str | None = None
    timezone: str = "America/New_York"

    def requests(self) -> list[IngestRequest]:
        """One request per template, archiving whatever version the source reports."""
        return [
            IngestRequest.model_validate({"template": t, "push": True})
            for t in self.templates
        ]


def load_groups(paths: list[Path]) -> dict[str, IngestGroup]:
    groups: dict[str, IngestGroup] = {}
    for path, entries in read_config_section(paths, INGEST_GROUPS_SECTION):
        if not isinstance(entries, dict):
            raise ConnectorConfigError(
                f"{path}: {INGEST_GROUPS_SECTION} must map group names to groups"
            )
        for name, entry in entries.items():
            try:
                groups[name] = IngestGroup.model_validate(
                    {**(entry or {}), "name": name}
                )
            except ValidationError as e:
                raise ConnectorConfigError(f"{path}: ingest group {name!r}: {e}") from e
    return groups


def groups() -> dict[str, IngestGroup]:
    """The ingest groups in the files in DCPY_CONFIG, by name."""
    return load_groups(config_paths_from_env())
