"""Where a build stage's output is: a connector (by registry name) and a key, the stage folder
of a build in the builds store, `{product}/{build id}/{stage}/`.

Each stage of a build (dcpy.lifecycle.builds.run) ends by pushing its output folder to its
location (`push`), and returns it; the next stage pulls what it reads (`pull`). The builds
connector caches what it pushed and pulled (stores.connectors, push_stage / pull_stage), so a
pull on the machine that pushed reads nothing from the store. Locations are plain values: an
orchestrator passes them between steps as JSON.

A stage with nothing to do (a recipe without a package section, say) returns an `empty`
location: nothing is pushed, and pulling it gives an empty folder without reading the store.
"""

import tempfile
from pathlib import Path
from typing import Protocol, runtime_checkable

from pydantic import BaseModel

from dcpy.lifecycle import products
from dcpy.lifecycle.stores.models import LAYOUT, BuildKey, BuildStage


@runtime_checkable
class StageStore(Protocol):
    """What a builds store connector does for stages (stores.connectors' builds connector)."""

    conn_type: str

    def push_stage(
        self, product: str, build_id: str, stage: str, source: Path
    ) -> BuildKey: ...

    def pull_stage(self, product: str, build_id: str, stage: str) -> Path: ...


class Location(BaseModel, frozen=True, extra="forbid"):
    connector: str  # the builds store connector's registry name
    product: str
    build_id: str
    stage: BuildStage
    # A folder within the stage's: one dataset's package (`package/{dataset}`).
    subpath: str = ""
    # Nothing was written: the stage had nothing to do (its receipt says why).
    empty: bool = False

    @property
    def build_key(self) -> BuildKey:
        return BuildKey.from_build_id(
            products.publishing_name(self.product), self.build_id, stage=self.stage
        )

    @property
    def key(self) -> str:
        """Its key in the store: `{product}/{build id}/{stage}[/{subpath}]`, in the builds
        layout (stores.models.LAYOUT)."""
        key = LAYOUT.path(self.build_key)
        return f"{key}/{self.subpath}" if self.subpath else key

    def at(self, subpath: str) -> "Location":
        """The folder `subpath` within this one."""
        joined = f"{self.subpath}/{subpath}" if self.subpath else subpath
        return self.model_copy(update={"subpath": joined})

    def __str__(self) -> str:
        return f"{self.connector}:{self.key}{' (empty)' if self.empty else ''}"


def _store(name: str) -> StageStore:
    from dcpy.lifecycle.connector_registry import connectors

    store = connectors[name]
    if not isinstance(store, StageStore):
        raise TypeError(
            f"Connector {name} ({type(store).__name__}) isn't a builds store: it can't "
            "push and pull a build's stages"
        )
    return store


def location(
    connector: str, product: str, build_id: str, stage: BuildStage
) -> Location:
    return Location(
        connector=connector, product=product, build_id=build_id, stage=stage
    )


def push(location: Location, source: Path) -> Location:
    """Push the local folder `source` to `location` (a whole stage folder). Returns it."""
    if location.subpath or location.empty:
        raise ValueError(f"Only a whole stage's folder is pushed, not {location}")
    _store(location.connector).push_stage(
        location.product, location.build_id, location.stage, Path(source)
    )
    return location


def empty(location: Location) -> Location:
    """`location`, as an output with nothing in it: nothing pushed."""
    return location.model_copy(update={"empty": True})


def pull(location: Location) -> Path:
    """`location`'s folder, local and read-only (see the builds connector's pull_stage)."""
    if location.empty:
        return Path(tempfile.mkdtemp(prefix=f"empty-{location.stage}-"))
    folder = _store(location.connector).pull_stage(
        location.product, location.build_id, location.stage
    )
    path = folder / location.subpath if location.subpath else folder
    if not path.is_dir():
        raise FileNotFoundError(f"Nothing at {location}")
    return path
