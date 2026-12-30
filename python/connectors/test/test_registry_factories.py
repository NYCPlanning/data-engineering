import os

import pytest

from dcpy.connectors.registry import ConnectorConfigError, ConnectorRegistry
from dcpy.connectors.web import WebConnector

BUILDS: list[dict] = []


def counting_factory(**kwargs) -> WebConnector:
    """Records each build, so tests can see when connectors are built."""
    BUILDS.append(kwargs)
    return WebConnector(conn_type=kwargs.get("conn_type", "file_download"))


def not_a_connector(**kwargs):
    return object()


def require(name: str) -> str:
    if name not in os.environ:
        raise ConnectorConfigError(f"Environment variable {name} isn't set")
    return os.environ[name]


@pytest.fixture(autouse=True)
def _reset_builds():
    BUILDS.clear()


def test_factories_are_lazy_and_read_kwargs_at_lookup(monkeypatch):
    reg = ConnectorRegistry()
    reg.register_factory(
        counting_factory,
        conn_type="one",
        kwargs=lambda: {"conn_type": require("ONE_TYPE")},
    )
    reg.register_factory(counting_factory, conn_type="two", kwargs={"x": 1})
    monkeypatch.setenv("ONE_TYPE", "file_download")  # after registering: read at lookup

    assert reg.list_registered() == ["one", "two"]
    assert BUILDS == []

    assert reg["one"] is reg["one"]
    assert BUILDS == [{"conn_type": "file_download"}]
    assert reg["two"] and BUILDS[-1] == {"x": 1}


def test_registration_is_kept_for_doctor():
    reg = ConnectorRegistry()
    reg.register_factory(
        counting_factory, conn_type="a", kwargs={"k": "v"}, origin="me"
    )
    reg["a"]
    registration = reg.registration("a")
    assert registration and registration.origin == "me"
    assert registration.resolved_kwargs() == {"k": "v"}
    assert reg.list_registered() == ["a"]


def test_missing_secret_fails_only_its_connector(monkeypatch):
    monkeypatch.delenv("MISSING_SECRET", raising=False)
    reg = ConnectorRegistry()
    reg.register_factory(
        counting_factory,
        conn_type="needs_secret",
        kwargs=lambda: {"token": require("MISSING_SECRET")},
    )
    reg.register_factory(counting_factory, conn_type="fine")

    assert reg["fine"].conn_type == "file_download"
    with pytest.raises(ConnectorConfigError, match="MISSING_SECRET") as e:
        reg["needs_secret"]
    assert "needs_secret" in "".join(e.value.__notes__)

    # a subregistry keeps it, and still raises only when it's looked up
    pulls = reg.pull
    assert pulls["fine"].conn_type == "file_download"
    assert "needs_secret" in pulls
    with pytest.raises(ConnectorConfigError, match="MISSING_SECRET"):
        pulls["needs_secret"]


def test_factory_must_return_a_connector():
    reg = ConnectorRegistry()
    reg.register_factory(not_a_connector, conn_type="bad")
    with pytest.raises(ConnectorConfigError, match="not a connector"):
        reg["bad"]


def test_missing_connector_names_the_hint():
    reg = ConnectorRegistry(hint="Run the setup.")
    with pytest.raises(Exception, match="Run the setup.") as e:
        reg["edm.recipes.datasets"]
    assert str(e.value).startswith(ConnectorRegistry.MISSING_CONN_ERROR_PREFIX)


def test_register_and_register_factory_replace_each_other():
    reg = ConnectorRegistry()
    reg.register_factory(counting_factory, conn_type="a")
    mine = WebConnector()
    reg.register(mine, conn_type="a")
    assert reg["a"] is mine
    assert reg.registration("a") is None
    assert BUILDS == []

    reg.register_factory(counting_factory, conn_type="a")
    assert reg["a"] is not mine
    assert len(BUILDS) == 1

    reg.clear()
    assert reg.list_registered() == []


def test_plain_registries_dont_share_state():
    a, b = ConnectorRegistry(), ConnectorRegistry()
    a.register(WebConnector())
    assert b.list_registered() == []
