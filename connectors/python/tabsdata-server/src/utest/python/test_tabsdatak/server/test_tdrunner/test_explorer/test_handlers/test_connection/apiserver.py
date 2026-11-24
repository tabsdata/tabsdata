#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

import json
import threading
import time
import urllib.parse
from collections.abc import Callable
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from tabsdatak.api import Secret
from tabsdatak.conn.localfile import LocalFileSrcConn

API = "/api/v1/internal/connection-catalogs"
NEXT_DUE = f"{API}/next-due"
DROP = "drop"
WAIT_SECONDS = 30
GRACE_SECONDS = 20.0
STORE_WINDOW_SECONDS = 75.0
POLL_SECONDS = 0.01


@dataclass(frozen=True)
class Stored:
    connection_id: str
    claim: str
    authorization: str
    body: bytes

    def outcome(self) -> dict[str, Any]:
        return json.loads(self.body)


def due(
    connection_id: str,
    base_path: Path,
    claim: int = 1,
    known_schema_hash: str | None = None,
    max_entities: int = 100,
    max_entities_bytes: int = 1024 * 1024,
    timeout_seconds: float = WAIT_SECONDS,
    grace_seconds: float = GRACE_SECONDS,
    store_window_seconds: float = STORE_WINDOW_SECONDS,
) -> dict[str, Any]:
    base_path.mkdir(parents=True, exist_ok=True)
    return {
        "project_id": "project",
        "connection_id": connection_id,
        "claim": claim,
        "connection": LocalFileSrcConn(base_path=Secret(str(base_path))).to_dict(),
        "secrets": [{"key": "SECRET_CONN__BASE_PATH", "value": str(base_path)}],
        "known_schema_hash": known_schema_hash,
        "max_entities": max_entities,
        "max_entities_bytes": max_entities_bytes,
        "timeout_seconds": timeout_seconds,
        "grace_seconds": grace_seconds,
        "store_window_seconds": store_window_seconds,
    }


class FakeApiserver:
    changed: threading.Condition
    dues: list[dict[str, Any]]
    next_due_answers: list[str | int]
    store_answers: dict[str, list[int]]
    asked: int
    authorizations: list[str]
    stores: list[Stored]
    server: ThreadingHTTPServer
    thread: threading.Thread

    def __init__(self) -> None:
        self.changed = threading.Condition()
        self.dues = []
        self.next_due_answers = []
        self.store_answers = {}
        self.asked = 0
        self.authorizations = []
        self.stores = []
        fake = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                fake.next_due(self)

            def do_PUT(self) -> None:
                fake.store(self)

            def log_message(self, *_: Any) -> None:
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    @property
    def url(self) -> str:
        host, port = self.server.server_address[:2]
        return f"http://{host}:{port}"

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()

    def hand_out(self, *dues: dict[str, Any]) -> None:
        with self.changed:
            self.dues.extend(dues)

    def eventually(self, condition: Callable[[], bool]) -> bool:
        deadline = time.monotonic() + WAIT_SECONDS
        with self.changed:
            while not condition():
                left = deadline - time.monotonic()
                if left <= 0:
                    return False
                self.changed.wait(min(left, POLL_SECONDS))
        return True

    def stored(self, connection_id: str) -> list[Stored]:
        with self.changed:
            return [each for each in self.stores if each.connection_id == connection_id]

    def stored_once(self, connection_id: str) -> Stored:
        assert self.eventually(lambda: self.stored(connection_id))
        [stored] = self.stored(connection_id)
        return stored

    def next_due(self, request: BaseHTTPRequestHandler) -> None:
        if request.path != NEXT_DUE:
            return answer(request, 404, {"error": "no route"})
        with self.changed:
            self.asked += 1
            self.authorizations.append(request.headers.get("Authorization", ""))
            scripted = self.next_due_answers.pop(0) if self.next_due_answers else 200
            data = self.dues.pop(0) if scripted == 200 and self.dues else None
            self.changed.notify_all()
        if scripted == DROP:
            request.close_connection = True
            return None
        if scripted != 200:
            return answer(request, int(scripted), {"error": "scripted"})
        return answer(request, 200, {"version": "v1", "context": {}, "data": data})

    def store(self, request: BaseHTTPRequestHandler) -> None:
        parsed = urllib.parse.urlparse(request.path)
        prefix, _, rest = parsed.path.partition(f"{API}/")
        connection_id, _, tail = rest.partition("/")
        if prefix or tail != "metadata":
            return answer(request, 404, {"error": "no route"})
        length = int(request.headers.get("Content-Length", "0"))
        body = request.rfile.read(length)
        claim = urllib.parse.parse_qs(parsed.query).get("claim", [""])[0]
        with self.changed:
            scripted = self.store_answers.get(connection_id, [])
            status = scripted.pop(0) if scripted else 200
            self.stores.append(
                Stored(
                    connection_id,
                    claim,
                    request.headers.get("Authorization", ""),
                    body,
                )
            )
            self.changed.notify_all()
        return answer(request, status, {"version": "v1", "context": {}, "data": None})


def answer(request: BaseHTTPRequestHandler, status: int, body: dict) -> None:
    content = json.dumps(body).encode("utf-8")
    request.send_response(status)
    request.send_header("Content-Type", "application/json")
    request.send_header("Content-Length", str(len(content)))
    request.end_headers()
    request.wfile.write(content)
