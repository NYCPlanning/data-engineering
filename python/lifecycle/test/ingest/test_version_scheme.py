"""An ingest template's `version_scheme:`: validated by name, enforced when archiving, and read
by dataset_versions for latest/freshest."""

import shutil
from datetime import datetime
from unittest import mock

import pytest

from dcpy.lifecycle import dataset_versions
from dcpy.lifecycle.ingest import connectors, plan, run, validate
from dcpy.lifecycle.launch import IngestRequest

from .shared import INGEST_DEF_DIR, RESOLVED

DATASOURCE = "one_to_many"


def _templates(tmp_path, scheme: str | None) -> object:
    """The test definitions, with `one_to_many` (and every dataset it archives) declaring
    `scheme`."""
    definitions = tmp_path / "definitions"
    shutil.copytree(INGEST_DEF_DIR, definitions)
    path = definitions / f"{DATASOURCE}.yml"
    text = path.read_text()
    if scheme:
        text = text.replace(
            f"id: {DATASOURCE}\n", f"id: {DATASOURCE}\nversion_scheme: {scheme}\n", 1
        )
    path.write_text(text)
    return definitions


class TestTemplateField:
    def test_parsed(self, tmp_path):
        definitions = _templates(tmp_path, "school_year")
        template = plan.read_definition_file(definitions / f"{DATASOURCE}.yml")
        assert template.version_scheme == "school_year"

    def test_registered_name_validates(self, tmp_path):
        definitions = _templates(tmp_path, "school_year")
        errors = validate.find_definition_file_validation_errors(
            DATASOURCE, definitions
        )
        assert "version_scheme" not in errors

    def test_unregistered_name_fails_validation(self, tmp_path):
        definitions = _templates(tmp_path, "schoolyear")
        errors = validate.find_definition_file_validation_errors(
            DATASOURCE, definitions
        )
        assert "isn't a registered version scheme" in errors["version_scheme"]

    def test_declared_schemes_cover_every_dataset_of_a_source(self, tmp_path):
        definitions = _templates(tmp_path, "school_year")
        declared = dataset_versions.read_declared_schemes(definitions)
        assert declared == {d.id: "school_year" for d in RESOLVED.datasets}


def _transform(definitions) -> run.Transformed:
    """Ingest the template, unversioned so plan can't check: its version is the run's date."""
    planned = run.plan(
        IngestRequest.model_validate({"template": DATASOURCE, "push": True}),
        definition_dir=definitions,
    )
    return run.transform(planned, run.extract(planned))


def _archived_versions() -> set[tuple[str, str]]:
    datastore = connectors.get_processed_datastore_connector()
    return {
        (ds, v)
        for ds, versions in datastore.list_archived_versions().items()
        for v in versions
    }


class TestEnforcedAtArchive:
    def test_version_outside_the_declared_scheme_isnt_archived(self, tmp_path):
        definitions = _templates(tmp_path, "school_year")
        with pytest.raises(ValueError, match="isn't a school_year version"):
            _transform(definitions)
        assert _archived_versions() == set()

    def test_version_in_the_declared_scheme_is_archived(self, tmp_path):
        transformed = _transform(_templates(tmp_path, "date"))
        assert {(a.id, a.version) for a in transformed.archived} == {
            (ds.id, ds.version) for ds in transformed.ingested
        }
        assert _archived_versions() == {(a.id, a.version) for a in transformed.archived}

    def test_no_declared_scheme_archives_anything(self, tmp_path):
        assert _transform(_templates(tmp_path, None)).archived

    def test_ingest_refuses_before_extracting(self, tmp_path):
        definitions = _templates(tmp_path, "school_year")
        with (
            mock.patch.object(run.extract_source, "extract_source") as source,
            pytest.raises(
                ValueError, match="'20240101' of test_dataset isn't a school"
            ),
        ):
            run.ingest(
                IngestRequest(template=DATASOURCE, version="20240101", push=True),
                definition_dir=definitions,
            )
        source.assert_not_called()


def test_freshest_and_latest_use_only_the_declared_scheme(tmp_path, monkeypatch):
    """dataset_versions reads the declared scheme for an ingest datastore's dataset."""
    datastore = connectors.get_processed_datastore_connector()
    definitions = _templates(tmp_path, "school_year")
    archived = {
        "2024-25": "2025-01-01",
        "2025-26": "2025-06-01",
        "20260101": "2026-01-01",
    }
    cls = type(datastore)
    monkeypatch.setattr(cls, "list_versions", lambda self, key, **_: list(archived))
    monkeypatch.setattr(
        cls,
        "get_archive_dates",
        lambda self, key: {v: datetime.fromisoformat(t) for v, t in archived.items()},
    )
    e = dataset_versions.eligibility(
        datastore, "test_dataset", template_dir=definitions
    )
    assert (e.declared, e.freshest, sorted(e.skipped)) == (
        True,
        "2025-26",
        ["20260101"],
    )
    assert dataset_versions.latest(
        datastore, "test_dataset", template_dir=definitions
    ) == ("2025-26")
    # Undeclared, 20260101 was archived last, so the school years are the ones skipped.
    assert dataset_versions.freshest(
        datastore, "test_dataset", template_dir=tmp_path
    ) == ("20260101")
