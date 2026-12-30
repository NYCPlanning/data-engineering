from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import MagicMock, patch

import geopandas as gpd
import pandas as pd
import pytest
from shapely import MultiPoint, Point

from dcpy.lifecycle import data_loader
from dcpy.lifecycle.builds.models import InputDataset


def _write_parquet(dir: str, n_rows: int) -> Path:
    filepath = Path(dir) / "test.parquet"
    pd.DataFrame({"my col": range(n_rows)}).to_parquet(filepath, index=False)
    return filepath


def _if_exists_seq(pg_client) -> list[str]:
    return [
        call.kwargs.get("if_exists", call.args[2] if len(call.args) > 2 else "replace")
        for call in pg_client.insert_dataframe.call_args_list
    ]


def test_load_parquet_chunked_creates_from_sample_then_appends(monkeypatch):
    # 5 rows at batch size 2 -> the sample creates the table, which is emptied,
    # then 3 batches append
    monkeypatch.setattr(data_loader, "PARQUET_LOAD_BATCH_SIZE", 2)
    pg_client = MagicMock()

    with TemporaryDirectory() as dir:
        filepath = _write_parquet(dir, 5)
        data_loader._load_parquet_chunked(filepath, "my_table", pg_client)

    assert _if_exists_seq(pg_client) == ["replace", "append", "append", "append"]
    pg_client.truncate_table.assert_called_once_with("my_table")
    appended = [c.args[0] for c in pg_client.insert_dataframe.call_args_list[1:]]
    assert sum(len(df) for df in appended) == 5

    # columns are sanitized before insert, and the pk is added once at the end
    first_df = pg_client.insert_dataframe.call_args_list[0].args[0]
    assert list(first_df.columns) == ["my_col"]
    pg_client.add_pk.assert_called_once_with("my_table", "ogc_fid")


def test_load_dataset_into_pg_streams_geoparquet(monkeypatch, tmp_path):
    monkeypatch.setattr(data_loader, "PARQUET_LOAD_BATCH_SIZE", 2)
    filepath = tmp_path / "geo.parquet"
    gpd.GeoDataFrame(
        {"my col": [1, 2, None], "ogc_fid": [7, 8, 9]},
        geometry=[Point(0, 0), None, MultiPoint([(0, 0), (1, 1)])],
        crs="EPSG:2263",
    ).to_parquet(filepath)
    pg_client = MagicMock()
    pg_client.schema = "test_schema"
    dataset = InputDataset(id="geo", version="v1", source="x", file_type="parquet")

    data_loader.load_dataset_into_pg(dataset, pg_client, filepath)

    assert _if_exists_seq(pg_client) == ["replace", "append", "append"]
    frames = [c.args[0] for c in pg_client.insert_dataframe.call_args_list]
    assert all(isinstance(df, gpd.GeoDataFrame) for df in frames)
    # the table is created with the file's mix of geometry types
    assert set(frames[0].geom_type.dropna()) == {"Point", "MultiPoint"}
    assert all(list(df.columns) == ["my_col", "geometry"] for df in frames)
    assert all(df["my_col"].dtype == "float64" for df in frames)


def test_load_parquet_chunked_skips_pk_when_not_requested(monkeypatch):
    monkeypatch.setattr(data_loader, "PARQUET_LOAD_BATCH_SIZE", 2)
    pg_client = MagicMock()

    with TemporaryDirectory() as dir:
        filepath = _write_parquet(dir, 3)
        data_loader._load_parquet_chunked(
            filepath, "my_table", pg_client, include_ogc_fid_col=False
        )

    pg_client.add_pk.assert_not_called()


def test_load_dataset_into_pg_resolves_specific_file_from_directory(tmp_path):
    """A connector's pull() can return a directory rather than a single file (e.g.
    edm.private, which downloads the whole version folder) - custom.filename must
    pick the right one, the same fallback load_dataset_into_duckdb already has.
    Regression test for a real recipe (dcp_cscl_temp_mock_previous_release) that
    crashed with IsADirectoryError before this fallback existed on the pg path."""
    data_dir = tmp_path / "multi_csv_dataset"
    data_dir.mkdir()

    pd.DataFrame({"id": [1, 2], "name": ["Alice", "Bob"]}).to_csv(
        data_dir / "file1.csv", index=False
    )
    pd.DataFrame(
        {"project_id": [101, 102], "title": ["Project A", "Project B"]}
    ).to_csv(data_dir / "projects.csv", index=False)

    dataset = InputDataset(
        id="multi_csv",
        version="v1",
        source="test_source",
        file_type="csv",
        import_as="projects_table",
        custom={"filename": "projects.csv"},
    )
    pg_client = MagicMock()
    pg_client.schema = "test_schema"

    data_loader.load_dataset_into_pg(
        ds=dataset,
        pg_client=pg_client,
        local_dataset_path=data_dir,  # a directory, not a file
    )

    inserted = pg_client.insert_dataframe.call_args.args[0]
    assert list(inserted.columns) == ["project_id", "title"]
    assert inserted["title"].tolist() == ["Project A", "Project B"]


def test_load_df_drops_loader_owned_columns():
    pg_client = MagicMock()
    df = pd.DataFrame(
        {
            "ogc_fid": [1, 2],
            "version": ["25Q4", "26Q2"],
            "data_library_version": ["20240101", "20240101"],
        }
    )

    data_loader._load_df(df, "my_table", pg_client)

    inserted = pg_client.insert_dataframe.call_args.args[0]
    assert list(inserted.columns) == ["version"]
    pg_client.add_pk.assert_called_once_with("my_table", "ogc_fid")


def test_pull_dataset_downloads_a_shared_directory_once(
    create_buckets, tmp_path, monkeypatch
):
    """Two recipe inputs reading different files from one edm.private version share a
    single download, and a later load reuses it."""
    from dcpy.connectors.hybrid_pathed_storage import (
        PathedStorageConnector,
        StorageType,
    )
    from dcpy.lifecycle import config, connector_registry
    from dcpy.lifecycle.stores.connectors import PrivateConnector
    from dcpy.utils import s3

    from .conftest import TEST_BUCKET

    for name in ["a.csv", "b.csv"]:
        s3.client().put_object(
            Bucket=TEST_BUCKET, Key=f"datasets/shared_dir/26B/{name}", Body=b"x\n1\n"
        )
    private = PrivateConnector.create(
        storage=PathedStorageConnector.from_storage_kwargs(
            conn_type="edm.private",
            storage_backend=StorageType.S3,
            s3_bucket=TEST_BUCKET,
            s3_endpoint_url="https://s3.amazonaws.com",  # where moto intercepts
            root_folder="datasets",
            _validate_root_path=False,
        )
    )
    connector_registry.connectors.register(private, conn_type="edm.private")
    monkeypatch.setattr(config, "local_data_path_for_stage", lambda _: tmp_path)

    inputs = [
        InputDataset(
            id="shared_dir",
            version="26B",
            source="edm.private",
            file_type="csv",
            import_as=f"ds_{name}",
            custom={"filename": f"{name}.csv"},
        )
        for name in ["a", "b"]
    ]
    try:
        with patch.object(
            PathedStorageConnector,
            "pull",
            autospec=True,
            side_effect=PathedStorageConnector.pull,
        ) as pull:
            paths = {
                data_loader.pull_dataset(ds, stage="builds.load")
                for _ in range(2)  # two loads
                for ds in inputs
            }
    finally:
        connector_registry.reload()

    assert pull.call_count == 1
    assert paths == {tmp_path / "shared_dir" / "26B"}


def test_load_dataset_into_engine_picks_the_loader_by_engine_name(
    monkeypatch, tmp_path
):
    pg_loader, duckdb_loader = MagicMock(return_value="a"), MagicMock(return_value="b")
    monkeypatch.setitem(data_loader._LOADERS, "postgres", pg_loader)
    monkeypatch.setitem(data_loader._LOADERS, "duckdb", duckdb_loader)
    ds, engine = InputDataset(id="x", version="1"), MagicMock()

    assert data_loader.load_dataset_into_engine(ds, "duckdb", engine, tmp_path) == "b"
    duckdb_loader.assert_called_once_with(ds, engine, local_dataset_path=tmp_path)
    pg_loader.assert_not_called()

    with pytest.raises(Exception, match="No loader for engine 'sqlite'"):
        data_loader.load_dataset_into_engine(ds, "sqlite", engine, tmp_path)


def test_pull_dataset_reads_a_published_versions_build_output(
    create_buckets, tmp_path, monkeypatch
):
    """A published version holds its build's stage folders: an input that names no stage
    gets the build's output, not the whole version."""
    from dcpy.connectors.hybrid_pathed_storage import (
        PathedStorageConnector,
        StorageType,
    )
    from dcpy.lifecycle import config, connector_registry
    from dcpy.lifecycle.stores.connectors import PublishedConnector
    from dcpy.lifecycle.stores.models import LAYOUT, PublishKey
    from dcpy.utils import s3

    from .conftest import TEST_BUCKET

    root = LAYOUT.path(PublishKey("prev", "26v1"))
    for key in ["build/dataset_files/a.csv", "package/prev/dataset_files/a.csv"]:
        s3.client().put_object(Bucket=TEST_BUCKET, Key=f"{root}/{key}", Body=b"x\n1\n")
    published = PublishedConnector.create(
        storage=PathedStorageConnector.from_storage_kwargs(
            conn_type="edm.publishing.published",
            storage_backend=StorageType.S3,
            s3_bucket=TEST_BUCKET,
            s3_endpoint_url="https://s3.amazonaws.com",  # where moto intercepts
            root_folder="",
            _validate_root_path=False,
        )
    )
    connector_registry.connectors.register(
        published, conn_type="edm.publishing.published"
    )
    monkeypatch.setattr(config, "local_data_path_for_stage", lambda _: tmp_path)
    ds = InputDataset(
        id="prev", version="26v1", source="edm.publishing.published", file_type="csv"
    )
    try:
        path = data_loader.pull_dataset(ds, stage="builds.load")
    finally:
        connector_registry.reload()

    assert (path / "dataset_files" / "a.csv").exists()
    assert not (path / "package").exists()
