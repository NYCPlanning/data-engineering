"""Fake ingest stages for the Dagster ingest tests: they return the receipts
dcpy.lifecycle.ingest.run's stages would, without reading or writing anything."""

from dcpy.lifecycle.ingest import locations, run
from dcpy.lifecycle.ingest.models import ResolvedDataSource
from dcpy.lifecycle.launch import IngestRequest

RAW = "edm.recipes.raw_datasets"
DATASETS = "edm.recipes.datasets"
TIMESTAMP = "2026-12-23T12:00:00-05:00"


def planned(request: IngestRequest, *, already_archived: bool = False) -> run.Planned:
    version = request.version or "v1"
    definition = ResolvedDataSource.model_validate(
        {
            "id": request.template,
            "version": request.version,
            "attributes": {"name": request.template},
            "source": {"type": "local_file", "key": "unused"},
            "datasets": [
                {
                    "id": request.template,
                    "attributes": {"name": request.template},
                    "file_format": {"type": "csv"},
                }
            ],
        }
    )
    archived = (
        {request.template: locations.archive(DATASETS, request.template, version)}
        if already_archived
        else {}
    )
    return run.Planned(request=request, definition=definition, archived=archived)


def extracted(planned: run.Planned) -> run.Extracted:
    if planned.already_archived:
        return run.Extracted(
            location=locations.empty(planned.template), note=run.ALREADY_ARCHIVED
        )
    return run.Extracted(location=locations.archive(RAW, planned.template, TIMESTAMP))


def transformed(planned: run.Planned, extracted: run.Extracted) -> run.Transformed:
    if extracted.location.empty:
        return run.Transformed(
            raw=extracted.location, datasets=planned.archived, note=extracted.note
        )
    version = planned.version or "v1"
    archived = locations.archive(DATASETS, planned.template, version)
    return run.Transformed(
        raw=extracted.location,
        datasets={planned.template: archived},
        archived=[archived],
    )


class Stages:
    """Stand-ins for run.plan, run.extract and run.transform, recording what each was
    handed."""

    def __init__(self, *, already_archived: bool = False):
        self.already_archived = already_archived
        self.calls: dict[str, tuple] = {}

    def plan(self, request: IngestRequest, **_) -> run.Planned:
        self.calls["plan"] = (request,)
        return planned(request, already_archived=self.already_archived)

    def extract(self, planned: run.Planned, **_) -> run.Extracted:
        self.calls["extract"] = (planned,)
        return extracted(planned)

    def transform(
        self, planned: run.Planned, extracted: run.Extracted, **_
    ) -> run.Transformed:
        self.calls["transform"] = (planned, extracted)
        return transformed(planned, extracted)

    def ingest(self, request: IngestRequest, **_) -> run.Transformed:
        self.calls["ingest"] = (request,)
        p = planned(request, already_archived=self.already_archived)
        return transformed(p, extracted(p))

    def install(self, monkeypatch) -> "Stages":
        for name in ("plan", "extract", "transform", "ingest"):
            monkeypatch.setattr(run, name, getattr(self, name))
        return self
