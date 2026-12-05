from pathlib import Path

import pytest

from dcpy.connectors import registry as registry_module
from dcpy.connectors.registry import (
    ConnectorConfigError,
    ConnectorRegistry,
    interpolate,
    load_connector_specs,
)
from dcpy.connectors.web import WebConnector

BUILDS: list[dict] = []


def counting_factory(**kwargs) -> WebConnector:
    """Records each build, so tests can see when connectors are built."""
    BUILDS.append(kwargs)
    return WebConnector(conn_type=kwargs.get("conn_type", "file_download"))


def not_a_connector(**kwargs):
    return object()


FACTORY = f"{__name__}:counting_factory"


@pytest.fixture(autouse=True)
def _reset_builds():
    BUILDS.clear()


def _write(tmp_path: Path, name: str, text: str) -> Path:
    path = tmp_path / name
    path.write_text(text)
    return path


@pytest.mark.parametrize(
    "text, expected",
    [
        ("${A}", "a"),
        ("x-${A}-y", "x-a-y"),
        ("${UNSET:-d}", "d"),
        ("${EMPTY:-d}", "d"),
        ("${EMPTY-d}", ""),
        ("${UNSET-d}", "d"),
        ("${UNSET:-${A}}", "a"),
        ("${UNSET:-${ALSO_UNSET:-deep}}", "deep"),
        ("${UNSET:-}", ""),
        ("no vars", "no vars"),
    ],
)
def test_interpolate(text, expected):
    assert interpolate(text, {"A": "a", "EMPTY": ""}) == expected


def test_interpolate_walks_nested_values():
    value = {"a": ["${A}", 1, {"b": "${A}"}], "n": None}
    assert interpolate(value, {"A": "x"}) == {"a": ["x", 1, {"b": "x"}], "n": None}


def test_interpolate_unset_var_fails():
    with pytest.raises(ConnectorConfigError, match="SECRET isn't set"):
        interpolate("${SECRET}", {})


@pytest.mark.parametrize("text", ["${A", "${not a var}", "${A:x}"])
def test_interpolate_rejects_malformed(text):
    with pytest.raises(ConnectorConfigError):
        interpolate(text, {"A": "a"})


def test_later_files_override_earlier_by_name(tmp_path):
    first = _write(
        tmp_path,
        "first.yml",
        f"""
connectors:
  shared: {{factory: "{FACTORY}", kwargs: {{conn_type: first}}}}
  only_first: {{factory: "{FACTORY}"}}
""",
    )
    second = _write(
        tmp_path,
        "second.yml",
        f"""
connectors:
  shared: {{factory: "{FACTORY}", kwargs: {{conn_type: second}}}}
  only_second: {{factory: "{FACTORY}"}}
""",
    )
    specs = load_connector_specs([first, second])
    assert list(specs) == ["shared", "only_first", "only_second"]
    assert specs["shared"].kwargs == {"conn_type": "second"}

    reg = ConnectorRegistry.from_config([second, first])
    assert reg["shared"].conn_type == "first"


def test_config_paths_from_env(tmp_path, monkeypatch):
    a = _write(tmp_path, "a.yml", f'connectors: {{a: {{factory: "{FACTORY}"}}}}')
    b = _write(tmp_path, "b.yml", f'connectors: {{b: {{factory: "{FACTORY}"}}}}')
    monkeypatch.setenv("DCPY_CONFIG", f"{a}:{b}")
    assert ConnectorRegistry.from_config().list_registered() == ["a", "b"]


def test_registry_is_lazy(tmp_path, monkeypatch):
    path = _write(
        tmp_path,
        "c.yml",
        f"""
connectors:
  one: {{factory: "{FACTORY}", kwargs: {{conn_type: "${{ONE_TYPE}}"}}}}
  two: {{factory: "{FACTORY}"}}
""",
    )
    monkeypatch.setenv("DCPY_CONFIG", "")
    reg = ConnectorRegistry.from_config()  # nothing read yet
    monkeypatch.setenv("DCPY_CONFIG", str(path))
    monkeypatch.setenv("ONE_TYPE", "file_download")

    assert reg.list_registered() == ["one", "two"]
    assert BUILDS == []

    assert reg["one"] is reg["one"]
    assert BUILDS == [{"conn_type": "file_download"}]


def test_missing_secret_fails_only_its_connector(tmp_path, monkeypatch):
    path = _write(
        tmp_path,
        "c.yml",
        f"""
connectors:
  needs_secret: {{factory: "{FACTORY}", kwargs: {{token: "${{MISSING_SECRET}}"}}}}
  fine: {{factory: "{FACTORY}"}}
""",
    )
    monkeypatch.delenv("MISSING_SECRET", raising=False)
    reg = ConnectorRegistry.from_config([path])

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


def test_unknown_factory_fails_on_lookup(tmp_path):
    path = _write(
        tmp_path,
        "c.yml",
        """
connectors:
  no_module: {factory: "dcpy.no_such_module:Thing"}
  no_attr: {factory: "dcpy.connectors.web:NoSuchConnector"}
""",
    )
    reg = ConnectorRegistry.from_config([path])
    assert reg.list_registered() == ["no_module", "no_attr"]
    with pytest.raises(ConnectorConfigError, match="dcpy.no_such_module:Thing"):
        reg["no_module"]
    with pytest.raises(ConnectorConfigError, match="NoSuchConnector"):
        reg["no_attr"]


def test_factory_must_return_a_connector(tmp_path):
    path = _write(
        tmp_path,
        "c.yml",
        f'connectors: {{bad: {{factory: "{__name__}:not_a_connector"}}}}',
    )
    with pytest.raises(ConnectorConfigError, match="not a connector"):
        ConnectorRegistry.from_config([path])["bad"]


@pytest.mark.parametrize(
    "text, match",
    [
        ('connectors: {a: {factory: "no_colon"}}', "module.path:Callable"),
        ('connectors: {a: {factory: "m:f", kwarg: {}}}', "kwarg"),
        ("- a list", "mapping"),
    ],
)
def test_bad_config_files(tmp_path, text, match):
    path = _write(tmp_path, "c.yml", text)
    with pytest.raises(ConnectorConfigError, match=match):
        load_connector_specs([path])


def test_x_sections_hold_anchors(tmp_path):
    path = _write(
        tmp_path,
        "c.yml",
        f"""
x-common: &common
  conn_type: shared_type
connectors:
  a: {{factory: "{FACTORY}", kwargs: {{<<: *common}}}}
""",
    )
    assert ConnectorRegistry.from_config([path])["a"].conn_type == "shared_type"


def test_missing_file_names_dcpy_config(tmp_path):
    with pytest.raises(ConnectorConfigError, match="DCPY_CONFIG"):
        ConnectorRegistry.from_config([tmp_path / "nope.yml"]).list_registered()


def test_unset_dcpy_config_is_empty(monkeypatch):
    monkeypatch.delenv("DCPY_CONFIG", raising=False)
    reg = ConnectorRegistry.from_config()
    assert reg.list_registered() == []
    with pytest.raises(Exception, match="DCPY_CONFIG") as e:
        reg["edm.recipes.datasets"]
    assert str(e.value).startswith(ConnectorRegistry.MISSING_CONN_ERROR_PREFIX)


def test_register_overrides_config_and_reload_restores(tmp_path):
    path = _write(tmp_path, "c.yml", f'connectors: {{a: {{factory: "{FACTORY}"}}}}')
    reg = ConnectorRegistry.from_config([path])
    mine = WebConnector()
    reg.register(mine, conn_type="a")
    assert reg["a"] is mine
    assert BUILDS == []

    reg.clear()
    assert reg.list_registered() == []

    reg.reload()
    assert reg["a"] is not mine
    assert len(BUILDS) == 1


def test_plain_registries_dont_share_state():
    a, b = ConnectorRegistry(), ConnectorRegistry()
    a.register(WebConnector())
    assert b.list_registered() == []
    assert registry_module.DCPY_CONFIG_ENV_VAR == "DCPY_CONFIG"


def test_unknown_sections_are_ignored(tmp_path):
    path = tmp_path / "c.yml"
    path.write_text(
        'conectors: {}\nsomeone_elses: [1]\nx-anchor: 1\nconnectors: {a: {factory: "m:f"}}\n'
    )
    assert list(registry_module.load_connector_specs([path])) == ["a"]
    assert registry_module.unclaimed_config_sections(path) == [
        "conectors",
        "someone_elses",
    ]
    registry_module.register_config_section("someone_elses")
    try:
        assert registry_module.unclaimed_config_sections(path) == ["conectors"]
        assert registry_module.read_config_section([path], "someone_elses") == [
            (path, [1])
        ]
    finally:
        registry_module._CONFIG_SECTIONS.discard("someone_elses")
