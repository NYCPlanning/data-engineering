import pytest

from dcpy.gde.connectors.bytes import _sitemap
from dcpy.gde.connectors.bytes._connector import BytesConnector, _parse_latest_version


def test_facilities_urls():
    # facilities
    EXPECTED_CATALOG_URL = "https://www.nyc.gov/assets/planning/json/content/resources/dataset-archives/facilities.json"
    assert EXPECTED_CATALOG_URL == _sitemap.get_dataset_catalog_json_url(
        "facilities", "facilities"
    )

    VERSION = "25v1"
    v25_SHAPEFILE_URL = "https://s-media.nyc.gov/agencies/dcp/assets/files/zip/data-tools/bytes/facilities-database/facilities_25v1_shp.zip"

    assert v25_SHAPEFILE_URL == _sitemap.get_file_url(
        "facilities", "facilities", "shapefile", version=VERSION
    )

    HISTORICAl_VERSION = "24v1"
    HISTORICAL_CSV_URL = f"https://s-media.nyc.gov/agencies/dcp/assets/files/zip/data-tools/bytes/facilities-database/facilities_{HISTORICAl_VERSION}_csv.zip"

    assert HISTORICAL_CSV_URL == _sitemap.get_file_url(
        "facilities", "facilities", "csv", version=HISTORICAl_VERSION
    )

    DATA_DICT_URL = "https://s-media.nyc.gov/agencies/dcp/assets/files/excel/data-tools/bytes/facilities_datadictionary.xlsx"
    assert DATA_DICT_URL == _sitemap.get_file_url(
        "facilities", "facilities", "data_dictionary"
    )

    PDF_URL = "https://s-media.nyc.gov/agencies/dcp/assets/files/pdf/data-tools/bytes/facilities_readme.pdf"
    assert PDF_URL == _sitemap.get_file_url("facilities", "facilities", "readme")


def test_lion_differences_file():
    # The differences file page on bytes is a prime example of where everything needs an override

    EXPECTED_CATALOG_URL = "https://www.nyc.gov/assets/planning/json/content/resources/dataset-archives/lion-difference-files.json"
    assert EXPECTED_CATALOG_URL == _sitemap.get_dataset_catalog_json_url(
        "cscl", "lion_differences_file"
    ), "The catalogue url should be correct"

    EXPECTED_PAGE_URL = "https://apps.nyc.gov/content-api/v1/content/planning/resources/datasets/lion-difference-files"
    assert EXPECTED_PAGE_URL == _sitemap.get_most_recent_version_url(
        "cscl", "lion_differences_file"
    ), "The page url should be correct"

    VERSION = "25b"
    EXPECTED_FILE_URL = f"https://s-media.nyc.gov/agencies/dcp/assets/files/zip/data-tools/bytes/lion-differences-file/ldf_{VERSION}.zip"

    assert EXPECTED_FILE_URL == _sitemap.get_file_url(
        "cscl", "lion_differences_file", "shapefile", version=VERSION
    )


def _version_block(*lines):
    spans = "".join(
        f'<span class="display--block copy--lg">{line}</span>' for line in lines
    )
    return f'<p class="copy--lg">{spans}</p>'


@pytest.mark.parametrize(
    "lines, expected",
    [
        (["Latest Release: 26Q2.1", "Date of Data: June 2026"], "26q2.1"),
        (["Latest Version: 26Q2.1", "Latest Release: June 2026"], "26q2.1"),
        (["Latest Release: April 2026", "Date of Data: April 2026"], "april 2026"),
    ],
)
def test_parse_latest_version(lines, expected):
    assert _parse_latest_version(_version_block(*lines)) == expected


def test_parse_latest_version_without_label():
    with pytest.raises(AssertionError):
        _parse_latest_version(_version_block("Date of Data: June 2026"))


@pytest.mark.parametrize(
    "dataset, file_id, path",
    [
        (
            "housing_database_project_level_files",
            "shapefile_inactive_included",
            "housing-database/housing-project-level/nychdb_inactiveincluded_26q2.1_shp.zip",
        ),
        (
            "housing_database_by_2020_nta",
            "shapefile",
            "housing-database/housing-unit-summary/nychdb_nta_26q2.1_shp.zip",
        ),
        (
            "housing_database_by_community_district",
            "csv",
            "housing-database/housing-unit-summary/nychdb_community_26q2.1_csv.zip",
        ),
    ],
)
def test_developments_file_urls(dataset, file_id, path):
    assert _sitemap.get_file_url(
        "developments", dataset, file_id, version="26q2.1"
    ) == (
        "https://s-media.nyc.gov/agencies/dcp/assets/files/zip/data-tools/bytes/" + path
    )


@pytest.mark.parametrize(
    "key, expected",
    [
        ("lion", ("lion", "lion")),
        ("cscl.atomic_polygons", ("cscl", "atomic_polygons")),
        # a destination key: distribute and the version catalog name Bytes destinations so
        ("pluto.pluto.bytes", ("pluto", "pluto")),
        ("zoning.zoning_districts.bytes", ("zoning", "zoning_districts")),
    ],
)
def test_key_to_product_dataset(key, expected):
    assert BytesConnector()._key_to_product_dataset(key) == expected


def test_key_with_too_many_parts():
    with pytest.raises(AssertionError):
        BytesConnector()._key_to_product_dataset("a.b.c.d")


def test_stated_latest_version(monkeypatch):
    bytes_ = BytesConnector()
    monkeypatch.setattr(
        BytesConnector, "_parse_most_recent_version_from_html", lambda *_: "25v4"
    )
    assert bytes_.stated_latest_version("pluto.pluto.bytes") == "25v4"

    def unlabeled(*_):
        raise AssertionError("None of the labels was found")

    monkeypatch.setattr(
        BytesConnector, "_parse_most_recent_version_from_html", unlabeled
    )
    assert bytes_.stated_latest_version("pluto.pluto.bytes") is None


def test_pull_falls_back_to_the_destinations_url(monkeypatch, tmp_path):
    """A file the site map doesn't know is pulled from the url product metadata gives it."""
    downloaded = []
    monkeypatch.setattr(
        "dcpy.connectors.web.download_file",
        lambda url, path: downloaded.append((url, path)),
    )
    url = "https://example.com/files/zoning_districts_data_dictionary.xlsx"
    result = BytesConnector().pull_versioned(
        "zoning.zoning_features",
        version="20261031",
        destination_path=tmp_path,
        file_id="not_in_the_site_map",
        url=url,
    )
    assert downloaded == [(url, tmp_path / "zoning_districts_data_dictionary.xlsx")]
    assert result["path"] == tmp_path / "zoning_districts_data_dictionary.xlsx"

    # a mapped file ignores it
    BytesConnector().pull_versioned(
        "facilities",
        version="25v1",
        destination_path=tmp_path,
        file_id="shapefile",
        url=url,
    )
    assert downloaded[-1][0] == _sitemap.get_file_url(
        "facilities", "facilities", "shapefile", version="25v1"
    )
