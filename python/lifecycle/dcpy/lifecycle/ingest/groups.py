"""Ingest groups: templates ingested together on a schedule, registered by a setup function
(`register_group`; DCP's are in dcpy.gde.setup()).

```python
register_group(IngestGroup(
    name="open_data",
    cron="7 20 * * 6",            # optional: without one, the group is only launched by hand
    templates=["dpr_parksproperties", "lpc_landmarks"],
))
```

A scheduler launches one ingest per template (an IngestRequest with push) and relies on ingest
exiting early when the source's version is already archived. A later group replaces an earlier
one of the same name."""

import threading

from pydantic import BaseModel, ConfigDict, Field

from dcpy.lifecycle import setup
from dcpy.lifecycle.launch import IngestRequest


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


_groups: dict[str, IngestGroup] = {}
_lock = threading.Lock()


def register_group(group: IngestGroup) -> None:
    setup.ensure()
    with _lock:
        _groups[group.name] = group


def clear_groups() -> None:
    setup.ensure()
    with _lock:
        _groups.clear()


def groups() -> dict[str, IngestGroup]:
    """The registered ingest groups, by name. The first call runs DCPY_SETUP when no setup
    has run."""
    setup.ensure()
    with _lock:
        return dict(_groups)
