import pandas as pd
import pytest
import transform as build
from pipelines import acs_manual_update

from dcpy.lifecycle.builds.models import ImportedDataset, LoadResult

DOMAINS = acs_manual_update.DOMAINS


def acs_frame(geotype: str) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "geotype": [geotype],
            "geoid": ["MN0102"],
            "pop1c": [1.0],
            "pop1e": [100.0],
            "pop1m": [5.0],
            "pop1p": [None],
            "pop1z": [None],
        }
    )


@pytest.fixture
def load_result(tmp_path):
    datasets = {}
    for domain in DOMAINS:
        path = tmp_path / f"{domain}.parquet"
        acs_frame("NTA2010").to_parquet(path)
        name = f"dcp_pop_acs2010_{domain}"
        datasets[name] = {
            "20240524": ImportedDataset(
                id=name,
                version="20240524",
                file_type="parquet",
                destination=path,
                destination_type="file",
            )
        }
    workbook = tmp_path / "acs.xlsx"
    with pd.ExcelWriter(workbook) as writer:
        for domain, sheet in acs_manual_update.sheet_names("2024").items():
            acs_frame("NTA2020").to_excel(writer, sheet_name=sheet, index=False)
    datasets["dcp_pop_acs"] = {
        "2024": ImportedDataset(
            id="dcp_pop_acs",
            version="2024",
            file_type="xlsx",
            destination=workbook,
            destination_type="file",
        )
    }
    # as the build command gets it: through build_metadata.json
    loaded = LoadResult(name="factfinder", build_name="b", datasets=datasets)
    return LoadResult.model_validate_json(loaded.model_dump_json())


def test_acs_build_writes_to_output_dir(load_result, tmp_path, monkeypatch):
    out = tmp_path / "out"
    monkeypatch.setenv("BUILD_ENV_OUTPUT_DIR", str(out))

    acs_manual_update.build(load_result)

    for year in ["2010", "2024"]:
        df = pd.read_csv(out / "acs" / year / "acs.csv")
        assert set(df["domain"]) == set(DOMAINS)
        assert (out / "acs" / year / "metadata.json").exists()


def test_build_requires_load_result(monkeypatch):
    class Meta:
        load_result = None

    monkeypatch.setattr(build, "get_build_metadata", lambda _: Meta())
    with pytest.raises(AssertionError):
        build.build()
