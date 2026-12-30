import pytest

from dcpy.utils import postgres


@pytest.mark.parametrize(
    "test_inputs, expected_uri",
    [
        (
            ("local@local.local://person:pass", "db-1", "public"),
            "local@local.local://person:pass/db-1?options=--search_path%3Dpublic",
        ),
        (
            ("local@local.local://person:pass", "db-2", "pr_101"),
            "local@local.local://person:pass/db-2?options=--search_path%3Dpr_101,public",
        ),
    ],
)
def test_generate_engine_uri(test_inputs, expected_uri, monkeypatch):
    monkeypatch.delenv("PGOPTIONS", raising=False)
    actual_uri = postgres.generate_engine_uri(
        server_url=test_inputs[0],
        database=test_inputs[1],
        schema=test_inputs[2],
    )
    assert actual_uri == expected_uri


def test_generate_engine_uri_carries_pgoptions(monkeypatch):
    monkeypatch.setenv("PGOPTIONS", "-c jit=off -c default_transaction_read_only=off")
    assert postgres.generate_engine_uri("server", "db", "pr_101") == (
        "server/db?options=--search_path%3Dpr_101,public"
        "%20-c%20jit%3Doff%20-c%20default_transaction_read_only%3Doff"
    )


def test_get_integer_column_dtypes(monkeypatch):
    import pandas as pd

    client = postgres.PostgresClient.__new__(postgres.PostgresClient)
    client.schema = "s"
    columns = pd.DataFrame(
        {
            "column_name": ["a", "b", "c", "d", "e", "f", "g"],
            "data_type": [
                "smallint",
                "integer",
                "bigint",
                "numeric",
                "numeric",
                "double precision",
                "text",
            ],
            "numeric_scale": [0, 0, 0, 0, 2, None, None],
        }
    )
    monkeypatch.setattr(client, "execute_select_query", lambda *a, **k: columns)
    assert client.get_integer_column_dtypes("t") == {
        "a": "Int16",
        "b": "Int32",
        "c": "Int64",
        "d": "Int64",
    }


ENGINE_URI = (
    "postgresql://builder:s3cr%2Ft@db.example:5432/build?options=--search_path%3Dpublic"
)


class FakePopen:
    """Stands in for subprocess.Popen: yields canned stderr lines, exits with returncode."""

    calls: list[list[str]] = []

    def __init__(self, stderr_lines, returncode):
        self._stderr_lines = stderr_lines
        self._returncode = returncode

    def __call__(self, cmd, **kwargs):
        FakePopen.calls.append(cmd)
        assert kwargs["stderr"] is postgres.subprocess.PIPE
        assert "stdout" not in kwargs  # stdout goes straight to ours
        self.stderr = iter(self._stderr_lines)
        self.returncode = None
        return self

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.returncode = self._returncode
        return False


@pytest.fixture
def fake_psql(monkeypatch):
    def install(stderr_lines, returncode):
        FakePopen.calls = []
        monkeypatch.setattr(
            postgres.subprocess, "Popen", FakePopen(stderr_lines, returncode)
        )

    return install


def test_execute_file_via_shell_success(fake_psql, capsys, tmp_path):
    fake_psql(["NOTICE:  table does not exist, skipping\n"], 0)
    sql = tmp_path / "ok.sql"

    assert postgres.execute_file_via_shell(ENGINE_URI, sql, build_schema="b1") is None

    assert FakePopen.calls == [
        [
            "psql",
            ENGINE_URI,
            "--variable",
            "ON_ERROR_STOP=1",
            "--variable",
            "build_schema=b1",
            "-f",
            str(sql),
        ]
    ]
    # stderr is still streamed to our own stderr
    assert "NOTICE:  table does not exist" in capsys.readouterr().err


def test_execute_file_via_shell_error_carries_psql_stderr(fake_psql, capsys, tmp_path):
    noise = [f"NOTICE:  line {i}\n" for i in range(30)]
    error = [
        f"psql:{tmp_path}/bad.sql:3: ERROR:  permission denied for schema public\n",
        "LINE 1: CREATE TABLE foo (id int);\n",
    ]
    fake_psql(noise + error, 3)
    sql = tmp_path / "bad.sql"

    with pytest.raises(postgres.PsqlError) as exc_info:
        postgres.execute_file_via_shell(ENGINE_URI, sql)

    message = str(exc_info.value)
    assert message.startswith(f"{sql} has errors! psql exited 3:")
    assert "ERROR:  permission denied for schema public" in message
    assert "LINE 1: CREATE TABLE foo" in message
    # bounded to the last PSQL_ERROR_TAIL_LINES lines
    assert len(message.splitlines()) == postgres.PSQL_ERROR_TAIL_LINES + 1
    assert "line 0\n" not in message
    assert "ERROR:  permission denied" in capsys.readouterr().err


def test_execute_file_via_shell_never_leaks_connection(fake_psql, capsys, tmp_path):
    fake_psql(
        [
            f'psql: error: connection to "{ENGINE_URI}" failed\n',
            "password was s3cr/t, encoded s3cr%2Ft\n",
        ],
        2,
    )

    with pytest.raises(postgres.PsqlError) as exc_info:
        postgres.execute_file_via_shell(ENGINE_URI, tmp_path / "x.sql")

    for output in (str(exc_info.value), capsys.readouterr().err):
        assert ENGINE_URI not in output
        assert "s3cr" not in output
        assert "<engine_uri>" in output


def test_execute_file_via_shell_error_without_stderr(fake_psql, tmp_path):
    fake_psql([], 1)

    with pytest.raises(postgres.PsqlError, match="no stderr output"):
        postgres.execute_file_via_shell(ENGINE_URI, tmp_path / "x.sql")


def test_redact_connection_unparseable_uri():
    assert postgres._redact_connection("at postgresql://[bad", "postgresql://[bad") == (
        "at <engine_uri>"
    )
