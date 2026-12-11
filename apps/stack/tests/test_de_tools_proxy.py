"""de-tools as on Azure: one app, three containers on one localhost (apps/docker/README.md,
de-tools). Through the proxy on :8080, `/` is the QA streamlit app and `/notebooks/` is marimo's
editor, behind its password. Requests go from inside de-tools, whose network the proxy and marimo
share, so they hit the same localhost the sidecars do."""

import json

import pytest
from conftest import Stack

TOOLS = "de-tools"
MARIMO = "de-tools-marimo"
PROXY = "http://127.0.0.1:8080"

# GET a path without following redirects; prints status, Location and the start of the body.
_GET = """
import json, sys, urllib.error, urllib.request

class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None

opener = urllib.request.build_opener(NoRedirect)
try:
    r = opener.open(sys.argv[1], timeout=30)
except urllib.error.HTTPError as e:
    r = e
print(json.dumps({
    "status": r.status if hasattr(r, "status") else r.code,
    "location": r.headers.get("Location"),
    "set_cookie": r.headers.get("Set-Cookie"),
    "body": r.read(2000).decode("utf-8", "replace"),
}))
"""

# Open a websocket to streamlit through the proxy: the upgrade must reach it and come back.
_WEBSOCKET = """
import socket, sys
s = socket.create_connection(("127.0.0.1", 8080), timeout=30)
s.sendall(
    b"GET /_stcore/stream HTTP/1.1\\r\\n"
    b"Host: 127.0.0.1:8080\\r\\n"
    b"Upgrade: websocket\\r\\n"
    b"Connection: Upgrade\\r\\n"
    b"Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\\r\\n"
    b"Sec-WebSocket-Version: 13\\r\\n\\r\\n"
)
print(s.recv(1024).split(b"\\r\\n")[0].decode())
"""


@pytest.fixture(scope="module")
def tools(stack: Stack) -> Stack:
    running = stack.run("ps", "--status", "running", "--services").stdout.split()
    for service in (TOOLS, MARIMO, "de-tools-proxy"):
        if service not in running:
            pytest.fail(f"{service} isn't running")
    return stack


def _get(stack: Stack, path: str) -> dict:
    out = stack.exec(TOOLS, "python", "-c", _GET, PROXY + path).stdout
    return json.loads(out.strip().splitlines()[-1])


def test_root_is_streamlit(tools: Stack):
    health = _get(tools, "/_stcore/health")
    assert (health["status"], health["body"]) == (200, "ok")
    page = _get(tools, "/")
    assert page["status"] == 200
    assert "streamlit" in page["body"].lower()


def test_streamlit_websocket_upgrades(tools: Stack):
    status = tools.exec(TOOLS, "python", "-c", _WEBSOCKET).stdout.strip()
    assert status.startswith("HTTP/1.1 101"), status


def test_notebooks_is_marimo_behind_a_password(tools: Stack):
    assert _get(tools, "/notebooks/health")["status"] == 200

    bare = _get(tools, "/notebooks")
    assert (bare["status"], bare["location"]) == (301, "/notebooks/")

    # Without a session, the editor sends you to marimo's login page.
    editor = _get(tools, "/notebooks/")
    assert editor["status"] == 303
    assert editor["location"].endswith("/notebooks/auth/login?next=%2Fnotebooks%2F")
    login = _get(tools, "/notebooks/auth/login")
    assert login["status"] == 200
    assert "marimo" in login["body"].lower()

    # The password (MARIMO_PASSWORD) gets a session cookie.
    wrong = _get(tools, "/notebooks/?access_token=nope")
    assert not (wrong["set_cookie"] or "").strip()
    right = _get(tools, "/notebooks/?access_token=stack")
    assert right["set_cookie"]


def test_marimo_seeds_the_repos_notebooks(tools: Stack):
    found = tools.exec(MARIMO, "find", "/notebooks", "-name", "*.py").stdout.split()
    assert "/notebooks/lifecycle/edm_recipes.py" in found


def test_marimo_refuses_to_start_without_a_password(tools: Stack):
    result = tools.exec(
        MARIMO,
        "env",
        "-u",
        "MARIMO_PASSWORD",
        "/app/data-engineering/apps/docker/entrypoints/marimo.sh",
        check=False,
    )
    assert result.returncode != 0
    assert "MARIMO_PASSWORD" in result.stderr
