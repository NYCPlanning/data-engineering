"""prod_files: GR's delivery, read through the edm.private connector."""

import sys
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).parent.parent / "poc_validation"))

import prod_files  # noqa: E402


class FakeStore:
    def __init__(self):
        self.pulls = []
        self.storage = SimpleNamespace(
            list_files=lambda prefix: [
                (f"{prefix}SND.txt", None),
                (f"{prefix}ETL Working GDB.gdb/a00000001.gdbtable", None),
            ]
        )

    def pull(self, **kwargs):
        self.pulls.append(kwargs)
        return {"path": kwargs["destination_path"] / kwargs["filepath"]}


def test_list_files_skips_gdb_folders(monkeypatch):
    monkeypatch.setattr(prod_files, "_store", FakeStore)
    assert prod_files.list_files("26d") == {"SND.txt"}


def test_download_pulls_one_file_of_the_release(monkeypatch, tmp_path):
    store = FakeStore()
    monkeypatch.setattr(prod_files, "_store", lambda: store)
    path = prod_files.download("26d", "LDF.dat", tmp_path / "26d")
    assert path == tmp_path / "26d" / "LDF.dat"
    assert (tmp_path / "26d").is_dir()
    assert store.pulls == [
        dict(
            key="cscl_etl",
            version="26d",
            destination_path=tmp_path / "26d",
            filepath="LDF.dat",
        )
    ]
