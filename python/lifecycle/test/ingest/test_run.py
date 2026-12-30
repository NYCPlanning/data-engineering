import json
import shutil
from pathlib import Path
from unittest import mock

import geopandas as gpd
import pytest

from dcpy.connectors.ingest_datastore import Connector as IngestDatastoreConnector
from dcpy.lifecycle import events
from dcpy.lifecycle.ingest import connectors, locations, run
from dcpy.lifecycle.ingest.models import ArchivedDataSource, IngestedDataset
from dcpy.lifecycle.launch import IngestRequest
from dcpy.utils import metadata

from .shared import FAKE_VERSION, INGEST_DEF_DIR, TEST_DATASET_NAME

DATASOURCE = "one_to_many"
DATASET = TEST_DATASET_NAME
DATASETS = {DATASET, "downstream_dataset_2"}
RAW = "edm.recipes.raw_datasets"
PROCESSED = "edm.recipes.datasets"


def raw_storage() -> Path:
    return Path(str(connectors.get_raw_datastore_connector().storage.storage.root_path))


def storage() -> Path:
    return Path(
        str(connectors.get_processed_datastore_connector().storage.storage.root_path)
    )


def request(**kwargs) -> IngestRequest:
    return IngestRequest(
        **{"template": DATASOURCE, "version": FAKE_VERSION, "push": True, **kwargs}
    )


def plan(**kwargs) -> run.Planned:
    return run.plan(request(**kwargs), definition_dir=INGEST_DEF_DIR)


def ingest(**kwargs) -> run.Transformed:
    return run.ingest(request(**kwargs), definition_dir=INGEST_DEF_DIR)


@pytest.fixture
def planned() -> run.Planned:
    return plan()


@pytest.fixture
def extracted(planned) -> run.Extracted:
    return run.extract(planned)


@pytest.fixture
def transformed(planned, extracted) -> run.Transformed:
    return run.transform(planned, extracted)


class TestPlan:
    def test_resolves_the_template(self, planned):
        assert planned.template == DATASOURCE
        assert planned.version == FAKE_VERSION
        assert {ds.id for ds in planned.definition.datasets} == DATASETS
        assert planned.version_schemes == {ds: None for ds in DATASETS}
        assert not planned.reads_archive
        assert not planned.already_archived

    def test_writes_nothing(self, planned):
        assert not any(raw_storage().iterdir())
        assert not any(storage().iterdir())

    def test_archived_version_is_the_outcome(self, transformed):
        again = plan()
        assert again.already_archived
        assert again.archived == {
            ds: locations.archive(PROCESSED, ds, FAKE_VERSION) for ds in DATASETS
        }

    def test_overwrite_isnt_archived_already(self, transformed):
        assert not plan(overwrite=True).already_archived

    def test_partly_archived_isnt_archived_already(self, transformed):
        """A version only some datasets have isn't an early exit."""
        datastore = connectors.get_processed_datastore_connector()
        with mock.patch.object(
            type(datastore),
            "version_exists",
            lambda self, key, version, **_: key == DATASET,
        ):
            assert not plan().already_archived

    def test_without_push_never_archived_already(self, transformed):
        assert not plan(push=False).already_archived

    def test_round_trips_as_json(self, planned):
        dumped = json.loads(json.dumps(planned.model_dump(mode="json")))
        assert run.Planned.model_validate(dumped) == planned


class TestExtract:
    def test_pushes_raw_with_its_receipt(self, extracted):
        datasource = extracted.datasource
        assert datasource
        assert extracted.location == locations.archive(
            RAW, DATASOURCE, datasource.timestamp.isoformat()
        )
        folder = raw_storage() / extracted.location.key
        assert (folder / datasource.raw_filename).exists()
        archived = ArchivedDataSource.from_path(folder / locations.RECEIPT)
        assert archived == datasource

    def test_round_trips_as_json(self, extracted):
        dumped = json.loads(json.dumps(extracted.model_dump(mode="json")))
        assert run.Extracted.model_validate(dumped) == extracted

    def test_without_push_leaves_it_local(self):
        extracted = run.extract(plan(push=False))
        assert not extracted.location.archived and extracted.location.folder
        assert extracted.datasource
        folder = locations.pull(extracted.location)
        assert (folder / extracted.datasource.raw_filename).exists()
        assert (folder / locations.RECEIPT).exists()
        assert not any(raw_storage().iterdir())

    def test_archived_already_is_empty(self, transformed):
        with mock.patch.object(run.extract_source, "extract_source") as source:
            extracted = run.extract(plan())
        source.assert_not_called()
        assert extracted.location.empty
        assert extracted.note == run.ALREADY_ARCHIVED

    def test_stages_in_the_data_dir(self, extracted, lifecycle_data):
        assert extracted.datasource
        staged = list((lifecycle_data / "ingest" / "staging").glob("extract-*"))
        assert len(staged) == 1
        assert (staged[0] / extracted.datasource.raw_filename).exists()


class TestTransform:
    def test_pushes_each_dataset_with_its_receipt(self, transformed):
        assert set(transformed.datasets) == DATASETS
        assert transformed.archived == [
            locations.archive(PROCESSED, ds.id, FAKE_VERSION)
            for ds in transformed.ingested
        ]
        for ds in transformed.ingested:
            folder = storage() / ds.id / FAKE_VERSION
            assert (folder / f"{ds.id}.parquet").exists()
            receipt = IngestedDataset.from_path(folder / locations.RECEIPT)
            assert receipt == ds

    def test_round_trips_as_json(self, transformed):
        dumped = json.loads(json.dumps(transformed.model_dump(mode="json")))
        assert run.Transformed.model_validate(dumped) == transformed

    def test_reads_raw_from_the_cache(self, planned, extracted):
        """What extract pushed is cached on this machine: transform's pull reads nothing from
        the store."""
        shutil.rmtree(raw_storage() / DATASOURCE)
        transformed = run.transform(planned, extracted)
        assert {a.id for a in transformed.archived} == DATASETS

    def test_pulls_raw_from_the_store(self, planned, extracted):
        shutil.rmtree(locations.cache_path(extracted.location).parent)
        transformed = run.transform(planned, extracted)
        assert {a.id for a in transformed.archived} == DATASETS

    def test_version_from_the_extract_when_unversioned(self):
        planned = plan(version=None)
        extracted = run.extract(planned)
        assert extracted.datasource
        transformed = run.transform(planned, extracted)
        expected = extracted.datasource.timestamp.strftime("%Y%m%d")
        assert {ds.version for ds in transformed.ingested} == {expected}

    def test_run_details(self, planned, extracted):
        run_details = metadata.get_run_details()
        transformed = run.transform(planned, extracted, run_details=run_details)
        assert transformed.ingested[0].transformation.run_details == run_details

    def test_without_push_leaves_them_local(self):
        planned = plan(push=False)
        transformed = run.transform(planned, run.extract(planned))
        assert transformed.archived == []
        for ds in transformed.ingested:
            location = transformed.datasets[ds.id]
            assert not location.archived
            assert (locations.pull(location) / ds.filename).exists()
        assert not any(storage().iterdir())

    def test_archived_already_is_the_archived_versions(self, transformed):
        planned = plan()
        again = run.transform(planned, run.extract(planned))
        assert again.already_archived
        assert again.archived == [] and again.ingested == []
        assert again.datasets == planned.archived

    def test_same_data_isnt_pushed_again(self):
        """Without a version, plan can't tell it's archived: transform finds the same data."""
        planned = plan(version=None)
        extracted = run.extract(planned)
        first = run.transform(planned, extracted)
        with mock.patch.object(locations, "push") as push:
            again = run.transform(planned, extracted)
        push.assert_not_called()
        assert again.archived == []
        assert again.datasets == first.datasets

    def test_different_data_fails(self, planned, extracted, transformed):
        def different(self, key, version, path, **_):
            output_path = path / f"{key}.parquet"
            gpd.GeoDataFrame({"a": [None]}).set_geometry("a").to_parquet(output_path)
            return {"path": output_path}

        with mock.patch.object(IngestDatastoreConnector, "pull_versioned", different):
            with pytest.raises(
                FileExistsError, match="already exists and has different data."
            ):
                run.transform(planned, extracted)

    def test_emits_datasets_archived(self, planned, extracted, monkeypatch):
        seen: list = []
        monkeypatch.setattr(events, "_handlers", [("fake", seen.append)])
        transformed = run.transform(planned, extracted)
        [event] = seen
        assert isinstance(event, events.DatasetsArchived)
        assert event.store == PROCESSED
        assert {(d.key, d.version) for d in event.datasets} == {
            (a.id, a.version) for a in transformed.archived
        }

    def test_nothing_archived_emits_nothing(
        self, planned, extracted, transformed, monkeypatch
    ):
        seen: list = []
        monkeypatch.setattr(events, "_handlers", [("fake", seen.append)])
        run.transform(planned, extracted)
        assert seen == []


class TestIngest:
    def test_run(self):
        result = ingest()
        assert not result.already_archived
        assert {(a.id, a.version) for a in result.archived} == {
            (ds, FAKE_VERSION) for ds in DATASETS
        }
        assert (raw_storage() / result.ingested[0].raw_dataset_path).exists()
        for ds in result.ingested:
            assert (storage() / ds.dataset_path).exists()

    def test_archived_version_exits_before_extracting(self):
        ingest()
        with mock.patch.object(run.extract_source, "extract_source") as source:
            again = ingest()
        source.assert_not_called()
        assert again.already_archived
        assert (again.ingested, again.archived) == ([], [])

    def test_overwrite_replaces_and_emits(self, monkeypatch):
        """--overwrite is the explicit way to change an archived version: it rewrites it
        and still tells the catalog."""
        ingest()
        seen: list = []
        monkeypatch.setattr(events, "_handlers", [("fake", seen.append)])
        again = ingest(overwrite=True)
        assert not again.already_archived
        [event] = seen
        assert {(d.key, d.version) for d in event.datasets} == {
            (ds, FAKE_VERSION) for ds in DATASETS
        }

    def test_skip_archival(self):
        result = ingest(push=False)
        assert len(result.ingested) == 2
        assert not any(raw_storage().iterdir())
        assert not any(storage().iterdir())

    def test_datasets_filter(self):
        result = run.ingest(
            request(), definition_dir=INGEST_DEF_DIR, datasets=[DATASET]
        )
        assert [a.id for a in result.archived] == [DATASET]


class TestProcessArchivedDatasource:
    def test_standard(self, extracted):
        processed = run.process_archived_datasource(
            IngestRequest(template=DATASOURCE, push=True),
            definition_dir=INGEST_DEF_DIR,
        )
        assert processed.raw == extracted.location
        assert {a.id for a in processed.archived} == DATASETS
        for ds in processed.ingested:
            assert (storage() / ds.dataset_path).exists()

    def test_dataset_filter(self, extracted):
        processed = run.process_archived_datasource(
            IngestRequest(template=DATASOURCE),
            datasets=[DATASET],
            definition_dir=INGEST_DEF_DIR,
        )
        assert [ds.id for ds in processed.ingested] == [DATASET]

    def test_invalid_filter(self, extracted):
        with pytest.raises(
            ValueError,
            match="Declared dataset\\(s\\) \\{'invalid_dataset'\\} not found in datasource details.",
        ):
            run.process_archived_datasource(
                IngestRequest(template=DATASOURCE),
                datasets=["invalid_dataset"],
                definition_dir=INGEST_DEF_DIR,
            )
