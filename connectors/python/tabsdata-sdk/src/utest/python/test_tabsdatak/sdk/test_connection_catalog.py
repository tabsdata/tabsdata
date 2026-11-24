#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

# noinspection PyProtectedMember
# noinspection PyProtectedMember
from tabsdatak.sdk import _apiserver as a, tabsdata_server as ts


class _Clock:
    def __init__(self):
        self.now = 0.0
        self.sleeps: list[float] = []

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


@pytest.fixture
def clock(monkeypatch) -> _Clock:
    fake = _Clock()
    monkeypatch.setattr(ts, "time", fake)
    return fake


def _response(data) -> MagicMock:
    response = MagicMock()
    response.json.return_value = {"data": data}
    return response


def _server(read_timeout: float = 60) -> ts.TabsdataServer:
    server = ts.TabsdataServer.__new__(ts.TabsdataServer)
    server.connection = MagicMock()
    server.connection.timeout = (10, read_timeout)
    return server


def _catalogs(server, clock, refreshing, hold=0.0):
    waits = []
    refreshing = iter(refreshing)

    def _get(name, wait=None):
        waits.append(wait)
        clock.now += wait if hold is None else min(wait, hold)
        return _response({"collection": name, "refreshing": next(refreshing)})

    server.connection.connection_catalog_get.side_effect = _get
    return waits


def test_wait_long_polls_the_catalog_until_the_refresh_ends(clock):
    server = _server()
    waits = _catalogs(server, clock, [True, False], hold=None)
    seen = []
    catalog = server.wait_connection_refresh("crm", timeout=100, on_update=seen.append)
    assert catalog["refreshing"] is False
    assert waits == [55, 45]
    assert [c["refreshing"] for c in seen] == [True, False]
    assert clock.sleeps == []


def test_wait_stays_under_the_read_timeout(clock):
    server = _server(read_timeout=30)
    waits = _catalogs(server, clock, [True, False], hold=None)
    assert server.wait_connection_refresh("crm")["refreshing"] is False
    assert waits == [25, 25]


def test_wait_raises_with_the_last_catalog_when_the_budget_runs_out(clock):
    server = _server()
    _catalogs(server, clock, [True, True, True], hold=None)
    with pytest.raises(ts.WaitTimeout) as raised:
        server.wait_connection_refresh("crm", timeout=70)
    assert raised.value.last["refreshing"] is True
    assert raised.value.timeout == 70


def test_a_catalog_not_refreshing_needs_no_long_poll(clock):
    server = _server()
    waits = _catalogs(server, clock, [False])
    assert server.wait_connection_refresh("crm", timeout=10)["refreshing"] is False
    assert waits == [10]


def test_a_zero_wait_sleeps_between_reads(clock):
    server = _server(read_timeout=3)
    waits = _catalogs(server, clock, [True, False])
    server.wait_connection_refresh("crm")
    assert waits == [0, 0]
    assert clock.sleeps == [ts.WAIT_FIRST_INTERVAL]


class _Conn:
    pass


class _OtherConn:
    pass


class _PgSrc:
    pass


class _PgCdc:
    pass


class _PgDest:
    pass


def _def(type_, conn, **api):
    return SimpleNamespace(type_=type_, conn=conn, **api)


@pytest.fixture
def registry(monkeypatch):
    # noinspection PyProtectedMember
    from tabsdatak import _connectors

    monkeypatch.setattr(
        _connectors,
        "avail_srcs",
        lambda: {
            "pg-in": _def("pg-in", _Conn, src=_PgSrc),
            "other-in": _def("other-in", _OtherConn, src=_PgSrc),
        },
    )
    monkeypatch.setattr(
        _connectors,
        "avail_stream_srcs",
        lambda: {"pg-cdc": _def("pg-cdc", _Conn, src=_PgCdc)},
    )
    monkeypatch.setattr(
        _connectors,
        "avail_dests",
        lambda: {"pg-out": _def("pg-out", _Conn, dest=_PgDest)},
    )
    return f"{_Conn.__module__}:{_Conn.__qualname__}"


def test_compatibility_comes_from_the_local_connectors(registry):
    assert ts.connection_compatibility(registry) == {
        "types": ["pg-in", "pg-cdc", "pg-out"],
        "publishers": ["_PgSrc", "_PgCdc"],
        "subscribers": ["_PgDest"],
    }


def test_an_unknown_kind_is_compatible_with_nothing(registry):
    assert ts.connection_compatibility("x:Nope") == {
        "types": [],
        "publishers": [],
        "subscribers": [],
    }


def test_listed_connections_and_the_catalog_carry_their_compatibility(registry):
    server = _server()
    server.connection.connection_list.return_value = _response({
        "data": [{"collection": "crm", "kind": registry}]
    })
    server.connection.connection_catalog_get.return_value = _response({
        "collection": "crm",
        "kind": "x:Nope",
    })
    [row] = list(server.list_connections_generator(filter=["check_status:eq:ok"]))
    assert row["compatible"]["types"] == ["pg-in", "pg-cdc", "pg-out"]
    assert server.connection.connection_list.call_args.kwargs["request_filter"] == [
        "check_status:eq:ok"
    ]
    assert server.get_connection_catalog("crm")["compatible"]["types"] == []
    server.connection.connection_catalog_get.assert_called_once_with("crm", wait=None)
    server.connection.connection_refresh.return_value = _response({
        "collection": "crm",
        "kind": registry,
        "refreshing": True,
    })
    refreshed = server.refresh_connection("crm", wait=5)
    assert refreshed["compatible"]["types"] == ["pg-in", "pg-cdc", "pg-out"]
    assert refreshed["refreshing"] is True
    server.connection.connection_refresh.assert_called_once_with("crm", wait=5)


def _api(project: str | None = "p1") -> a.APIServer:
    api = a.APIServer("http://h:1")
    api.project = project
    api._active_project_name_for = project
    api._resolved_active_project_name = project
    api.get = MagicMock(return_value=MagicMock(status_code=200))
    api.post = MagicMock(return_value=MagicMock(status_code=202))
    api.put = MagicMock(return_value=MagicMock(status_code=200))
    api.delete = MagicMock(return_value=MagicMock(status_code=200))
    return api


def test_the_connection_list_narrows_to_the_active_project():
    api = _api()
    api.connection_list(request_filter=["kind:eq:m:C"], raise_for_status=False)
    path, params = api.get.call_args.args
    assert path == "/connections"
    assert params == {"filter": ["kind:eq:m:C", "project:eq:p1"]}
    api = _api(project=None)
    api.connection_list(raise_for_status=False)
    assert api.get.call_args.args == ("/connections", {})


def test_the_catalog_routes_are_scoped_to_the_project():
    api = _api()
    api.connection_catalog_get("crm", raise_for_status=False)
    assert api.get.call_args.args == (
        "/projects/p1/collections/crm/connection/catalog",
        {},
    )
    api.connection_catalog_get("crm", wait=55, raise_for_status=False)
    assert api.get.call_args.args == (
        "/projects/p1/collections/crm/connection/catalog",
        {"wait": 55},
    )
    api.connection_entity_list("crm", fields=True, request_len=5, raise_for_status=False)
    assert api.get.call_args.args == (
        "/projects/p1/collections/crm/connection/entities",
        {"len": 5, "fields": "true"},
    )
    with pytest.raises(a.NoProjectSelectedError):
        _api(project=None).connection_catalog_get("crm")


def test_a_check_posts_nothing_and_retries_no_busy_answer():
    api = _api()
    api.send_request = MagicMock(return_value=MagicMock(status_code=200))
    api.connection_check("crm", raise_for_status=False)
    assert api.send_request.call_args.args == (
        "post",
        "/projects/p1/collections/crm/connection/check",
        True,
    )
    assert api.send_request.call_args.kwargs == {"retry_busy": False}
    with pytest.raises(a.NoProjectSelectedError):
        _api(project=None).connection_check("crm")


def test_a_refresh_posts_its_wait_and_retries_no_busy_answer():
    api = _api()
    api.send_request = MagicMock(return_value=MagicMock(status_code=200))
    api.connection_refresh("crm", wait=55, raise_for_status=False)
    assert api.send_request.call_args.args == (
        "post",
        "/projects/p1/collections/crm/connection/refresh",
        True,
    )
    assert api.send_request.call_args.kwargs == {
        "retry_busy": False,
        "params": {"wait": 55},
    }
    api.connection_refresh("crm", raise_for_status=False)
    assert api.send_request.call_args.kwargs["params"] == {}


def test_a_check_returns_its_outcome():
    server = _server()
    outcome = {
        "connection_id": "C1",
        "collection": "crm",
        "check_status": "error",
        "check_error": "refused",
        "checked_on": 1,
    }
    server.connection.connection_check.return_value = _response(outcome)
    assert server.check_connection("crm") == outcome
    server.connection.connection_check.assert_called_once_with("crm")


def test_a_sample_posts_only_the_given_params_and_retries_no_busy_answer():
    api = _api()
    api.send_request = MagicMock(return_value=MagicMock(status_code=200))
    api.connection_sample("crm", entity="db.t", limit=5, raise_for_status=False)
    assert api.send_request.call_args.args == (
        "post",
        "/projects/p1/collections/crm/connection/sample",
        True,
    )
    assert api.send_request.call_args.kwargs == {
        "retry_busy": False,
        "json": {"entity": "db.t", "limit": 5},
    }
    api.connection_sample("crm", entities=["a", "b"], raise_for_status=False)
    assert api.send_request.call_args.kwargs["json"] == {"entities": ["a", "b"]}
    with pytest.raises(a.NoProjectSelectedError):
        _api(project=None).connection_sample("crm", entity="db.t")


def test_a_sample_returns_its_rows():
    server = _server()
    rows = {"entity": "db.t", "columns": ["id"], "rows": [[1]], "truncated": False}
    server.connection.connection_sample.return_value = _response(rows)
    assert server.sample_connection("crm", entity="db.t", limit=1) == rows
    server.connection.connection_sample.assert_called_once_with(
        "crm", entity="db.t", entities=None, limit=1
    )


@pytest.fixture
def busy_server():
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    hits = []

    class Busy(BaseHTTPRequestHandler):
        def do_POST(self):
            hits.append(self.path)
            body = b'{"error_description": "explorer_busy: retry after 7s"}'
            self.send_response(503)
            self.send_header("Retry-After", "7")
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    httpd = ThreadingHTTPServer(("127.0.0.1", 0), Busy)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{httpd.server_address[1]}", hits
    finally:
        httpd.shutdown()
        httpd.server_close()


@pytest.mark.parametrize(
    "call",
    [
        lambda api: api.connection_sample("crm", entity="db.t"),
        lambda api: api.connection_check("crm"),
    ],
    ids=["sample", "check"],
)
def test_a_busy_explorer_is_answered_once_with_its_retry_after(busy_server, call):
    url, hits = busy_server
    api = a.APIServer(url)
    api.project = "p1"
    with pytest.raises(a.APIServerError) as raised:
        call(api)
    assert (raised.value.status, raised.value.retry_after) == (503, 7.0)
    assert len(hits) == 1


def test_a_rate_limited_check_raises_with_its_status():
    server = _server()
    response = MagicMock(status_code=429, headers={})
    response.json.return_value = {"error_description": "rate_limited: retry after 9s"}
    server.connection.connection_check.side_effect = a.APIServerError.from_response(
        response
    )
    with pytest.raises(a.APIServerError) as raised:
        server.check_connection("crm")
    assert raised.value.status == 429
