"""Source hosts from the repo's real ingest templates and product metadata; checks stubbed."""

from pathlib import Path
from typing import ClassVar

import pytest

from dcpy import configuration
from dcpy.connectors import checks
from dcpy.connectors.checks import CheckResult, CheckStatus
from dcpy.connectors.registry import ConnectorRegistry, Pull
from dcpy.connectors.sftp import SFTPConnector
from dcpy.lifecycle import connectivity

REPO = Path(__file__).resolve().parents[3]
TEMPLATES = REPO / "ingest_templates"


class _OpenData(Pull):
    conn_type: str = "open_data"
    CHECK_URLS: ClassVar[tuple[str, ...]] = (
        "https://data.cityofnewyork.us/api/catalog/v1?limit=1",
    )

    def pull(self, key: str, destination_path: Path, **kwargs) -> dict:
        return {}


class _Bytes(_OpenData):
    conn_type: str = "bytes"
    CHECK_URLS = ("https://www.nyc.gov/", "https://s-media.nyc.gov/")


@pytest.fixture(scope="module")
def hosts() -> dict[str, connectivity.SourceHost]:
    registry: ConnectorRegistry = ConnectorRegistry()
    registry.register(_OpenData())
    registry.register(_Bytes())
    registry.register(
        SFTPConnector(
            conn_type="axway", hostname="securetransport.nyc.gov", username="", port=22
        )
    )
    found = connectivity.source_hosts(
        template_dir=TEMPLATES,
        metadata_dir=configuration.PRODUCT_METADATA_REPO_PATH,
        registry=registry,
    )
    return {f"{h.host}:{h.port}": h for h in found}


def test_source_hosts_from_repo_templates(hosts):
    # 19 today with only these three connectors; DCP's full registry adds its scrapers' hosts
    assert len(hosts) >= 15
    assert hosts == dict(sorted(hosts.items()))

    socrata = hosts["data.cityofnewyork.us:443"]
    assert len(socrata.templates) >= 50
    assert "dca_operatingbusinesses" in socrata.templates
    assert len(socrata.destinations) >= 50  # open_data destinations
    assert "cscl/2010_census_blocks:socrata" in socrata.destinations

    # arcgis: the server's subdomain, from the template's `server`
    assert "dcp_cscl_commonplace" in hosts["services6.arcgis.com:443"].templates
    # file_download: the URL's host, Jinja rendered away
    s_media = hosts["s-media.nyc.gov:443"]
    assert "dcp_boroboundaries" in s_media.templates
    assert s_media.url == "https://s-media.nyc.gov/"
    # a connector-typed source takes its connector's host, SFTP included
    axway = hosts["securetransport.nyc.gov:22"]
    assert "pluto_pts" in axway.templates
    assert axway.url == "sftp://securetransport.nyc.gov:22"

    # every template named is a real one, and storage sources (s3, edm.*) aren't hosts
    names = {p.stem for p in TEMPLATES.glob("*.yml")}
    used = {t for h in hosts.values() for t in h.templates}
    assert used <= names
    assert "dcp_projectbbls_cy" not in used  # an s3 source


def test_source_urls():
    registry = ConnectorRegistry()
    assert connectivity.source_urls(
        {"type": "api", "endpoint": "https://x.test:8443/a?b=1"}, registry
    ) == ["https://x.test:8443/"]
    assert connectivity.source_urls(
        {"type": "socrata", "org": "nys", "uid": "x"}, registry
    ) == ["https://data.ny.gov/"]
    assert connectivity.source_urls({"type": "s3", "key": "k"}, registry) == []
    assert connectivity.source_urls({"type": "unregistered"}, registry) == []


def test_check_source_hosts(monkeypatch):
    def fake(url, timeout=None):
        if "bad" in url:
            return CheckResult.failed("dns", "gaierror")
        return CheckResult(CheckStatus.OK, "HTTP 200")

    monkeypatch.setattr(checks, "check_url", fake)
    hosts = [
        connectivity.SourceHost("good.test", 443, "https://good.test/", ["a"]),
        connectivity.SourceHost("bad.test", 443, "https://bad.test/", ["b"]),
    ]
    results = connectivity.check_source_hosts(hosts)
    assert [(h.host, r.status, r.stage) for h, r in results] == [
        ("good.test", CheckStatus.OK, None),
        ("bad.test", CheckStatus.FAIL, "dns"),
    ]
