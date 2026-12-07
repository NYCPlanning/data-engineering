"""An ingest template's `version_scheme:`: validated by name, enforced when archiving, and read
by dataset_versions for latest/freshest."""

import shutil
from datetime import datetime

import pytest

from dcpy.lifecycle import dataset_versions
from dcpy.lifecycle.ingest import connectors, plan, run, validate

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


@pytest.fixture
def processed(tmp_path):
    staging = tmp_path / ".staging"
    run.extract_and_archive_raw_dataset(
        resolved_definition=RESOLVED,
        staging_dir=staging,
        push=True,
        setup_staging_dir=True,
    )
    return run.process_datasets(staging_dir=staging)  # version 20240101


class TestEnforcedAtArchive:
    def test_version_outside_the_declared_scheme_isnt_archived(
        self, tmp_path, processed
    ):
        definitions = _templates(tmp_path, "school_year")
        with pytest.raises(ValueError, match="isn't a school_year version"):
            run.archive_transformed_datasets(
                staging_dir=tmp_path / ".staging", definition_dir=definitions
            )
        datastore = connectors.get_processed_datastore_connector()
        assert not any(datastore.version_exists(d.id, d.version) for d in processed)

    def test_version_in_the_declared_scheme_is_archived(self, tmp_path, processed):
        definitions = _templates(tmp_path, "date")
        run.archive_transformed_datasets(
            staging_dir=tmp_path / ".staging", definition_dir=definitions
        )
        datastore = connectors.get_processed_datastore_connector()
        assert all(datastore.version_exists(d.id, d.version) for d in processed)

    def test_no_declared_scheme_archives_anything(self, tmp_path, processed):
        run.archive_transformed_datasets(
            staging_dir=tmp_path / ".staging", definition_dir=_templates(tmp_path, None)
        )

    def test_ingest_refuses_before_extracting(self, tmp_path):
        definitions = _templates(tmp_path, "school_year")
        with pytest.raises(
            ValueError, match="'20240101' of test_dataset isn't a school"
        ):
            run.ingest(
                DATASOURCE,
                version="20240101",
                push=True,
                staging_dir=tmp_path / ".staging",
                definition_dir=definitions,
            )
        assert not (tmp_path / ".staging" / "datasource.json").exists()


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
