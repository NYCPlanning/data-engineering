from pathlib import Path

from dcpy.connectors.checks import CheckResult, CheckStatus, ConnectorCheck
from dcpy.connectors.registry import ConnectorRegistry, Pull
from dcpy.lifecycle.connectivity import SourceHost
from pages.connectors import helpers


class _Web(Pull):
    conn_type: str = "web"

    def pull(self, key: str, destination_path: Path, **kwargs) -> dict:
        return {}


def test_connectors_frame_survives_build_failures():
    registry = ConnectorRegistry()
    registry.register(_Web())
    registry.register_factory(
        lambda: (_ for _ in ()).throw(KeyError("X")), conn_type="broken"
    )
    frame = helpers.connectors_frame(registry).set_index("name")
    assert frame.loc["web", "class"].endswith("_Web")
    assert frame.loc["broken", "class"].startswith("(failed to build: KeyError")


def test_results_and_failures_csv():
    host = SourceHost("blocked.test", 443, "https://blocked.test/", ["t1"], ["p/d:x"])
    results = helpers.results_frame(
        [
            ConnectorCheck("web", "W", CheckResult.not_implemented()),
            ConnectorCheck(
                "store", "S", CheckResult(CheckStatus.OK, "listed", None, 3)
            ),
        ],
        [(host, CheckResult.failed("tcp", "timed out", 10.0))],
    )
    assert list(results.columns) == helpers.RESULT_COLUMNS
    assert list(results["status"]) == ["not implemented", "ok", "fail"]

    csv = helpers.failures_csv(results).splitlines()
    assert csv[0] == ",".join(helpers.RESULT_COLUMNS)
    assert csv[1:] == ['host,blocked.test:443,fail,tcp,10.0,timed out,"t1, p/d:x"']

    hosts = helpers.hosts_frame([host])
    assert hosts.iloc[0].to_dict() == {
        "host": "blocked.test",
        "port": 443,
        "templates": 1,
        "destinations": 1,
        "used_by": "t1, p/d:x",
    }
