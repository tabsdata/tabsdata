#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

import multiprocessing
import os
import signal
import socket
import sys
import threading
import time
from pathlib import Path

import httpx
import pytest
from fastapi.testclient import TestClient

from tabsdatak.api import Secret
from tabsdatak.conn.localfile import LocalFileSrcConn
from tabsdatak.server._tdrunner.explorer._handlers.connection.explorer import (
    MAX_SAMPLE_ROWS,
)
from tabsdatak.server._tdrunner.explorer._handlers.connection.service import (
    ExplorerService,
    ExplorerSettings,
    create_app,
)
from tabsdatak.server._tdrunner.explorer._handlers.connection.worker import (
    Worker,
    WorkerPool,
)
from tabsdatak.server._tdrunner.explorer.commands.explorer import build_command_parser
from tabsdatak.server._tdrunner.explorer.commands.explorer.runner import (
    ConnectionExplorerRunner,
    explorer_server,
)
from test_tabsdatak.server.test_tdrunner.test_explorer.test_handlers.test_connection import (  # noqa: E501
    fakes,
)
from test_tabsdatak.server.test_tdrunner.test_explorer.test_handlers.test_connection.fakes import (  # noqa: E501
    CALLED,
    ENTERED,
    RELEASE,
    TOKEN,
    write_scenario,
)

pytestmark = [pytest.mark.unit, pytest.mark.tabsdatak]

AUTHORIZATION = {"Authorization": f"Bearer {TOKEN}"}
WAIT_SECONDS = 30
SHORT_TIMEOUT = 0.05
HANG_TIMEOUT = 1.0
GRACE_SECONDS = 4.0
TOKEN_VARIABLE = "TD_EXPLORER_TEST_TOKEN"


class Explorer:
    service: ExplorerService
    client: TestClient

    def __init__(self, settings: ExplorerSettings):
        self.service = ExplorerService(settings, prepare=fakes.install)
        self.client = TestClient(create_app(self.service))

    def post(self, path: str, body: dict, headers: dict | None = None):
        return self.client.post(
            path,
            json=body,
            headers=AUTHORIZATION if headers is None else headers,
        )

    def sample(self, body: dict, headers: dict | None = None):
        return self.post("/sample", body, headers)

    def check(self, body: dict, headers: dict | None = None):
        return self.post("/check", body, headers)


def settings_of(
    max_concurrent_samples: int = 4, max_concurrent_metadata: int = 2
) -> ExplorerSettings:
    return ExplorerSettings(
        token=TOKEN,
        max_concurrent_samples=max_concurrent_samples,
        max_concurrent_metadata=max_concurrent_metadata,
    )


@pytest.fixture
def make_explorer():
    made: list[Explorer] = []

    def make(
        max_concurrent_samples: int = 4,
        max_concurrent_metadata: int = 2,
        settings: ExplorerSettings | None = None,
    ):
        made.append(
            Explorer(
                settings or settings_of(max_concurrent_samples, max_concurrent_metadata)
            )
        )
        made[-1].client.__enter__()
        return made[-1]

    yield make
    for each in made:
        each.client.__exit__(None, None, None)


def call(
    base_path: Path, timeout: float = WAIT_SECONDS, grace: float = GRACE_SECONDS
) -> dict:
    base_path.mkdir(parents=True, exist_ok=True)
    return {
        "connection": LocalFileSrcConn(base_path=Secret(str(base_path))).to_dict(),
        "secrets": [{"key": "SECRET_CONN__BASE_PATH", "value": str(base_path)}],
        "timeout_seconds": timeout,
        "grace_seconds": grace,
    }


def request(
    base_path: Path,
    *entities: str,
    limit: int = 5,
    timeout: float = WAIT_SECONDS,
    grace: float = GRACE_SECONDS,
) -> dict:
    return {
        **call(base_path, timeout, grace),
        "entities": [{"fqn": entity} for entity in entities or ("t1",)],
        "limit": limit,
        "max_bytes": 1024 * 1024,
    }


def in_thread(call) -> tuple[threading.Thread, list]:
    answers: list = []
    thread = threading.Thread(target=lambda: answers.append(call()), daemon=True)
    thread.start()
    return thread, answers


def eventually(condition) -> bool:
    deadline = time.monotonic() + WAIT_SECONDS
    while not condition():
        if time.monotonic() > deadline:
            return False
        time.sleep(0.01)
    return True


def entered(base: Path) -> bool:
    return eventually((base / ENTERED).exists)


def workers_of(pool: WorkerPool) -> list[Worker]:
    with pool.lock:
        return [*pool.idle, *pool.busy]


def warmed(pool: WorkerPool) -> list[Worker]:
    pool.warm()
    idle = workers_of(pool)
    for each in idle:
        each.wait_ready(time.monotonic() + WAIT_SECONDS)
    return idle


def all_workers(service: ExplorerService) -> list[Worker]:
    return [
        *workers_of(service.samples),
        *workers_of(service.metadata),
    ]


def sampled_pid(service: Explorer, base: Path) -> int:
    answer = service.sample(request(base, "pid"))
    return answer.json()["result"]["samples"][0]["rows"][0][0]


def test_health_needs_no_token(make_explorer):
    answer = make_explorer().client.get("/health")
    assert answer.status_code == 200
    assert answer.json() == {"status": "ok"}


@pytest.mark.parametrize(
    "headers",
    [{}, {"Authorization": "Bearer wrong"}, {"Authorization": TOKEN}],
    ids=["missing", "wrong", "not bearer"],
)
def test_a_sample_without_the_service_token_is_refused(
    make_explorer, tmp_path, headers
):
    answer = make_explorer().sample(request(tmp_path / "a"), headers)
    assert answer.status_code == 401
    assert not (tmp_path / "a" / CALLED).exists()


def test_a_sample_answers_the_rows_the_explorer_read(make_explorer, tmp_path):
    answer = make_explorer().sample(request(tmp_path / "a", "t1", "t2", limit=1))
    assert answer.status_code == 200
    assert answer.json() == {
        "status": "succeeded",
        "result": {
            "samples": [
                {
                    "entity": "t1",
                    "columns": ["id", "name"],
                    "rows": [[1, "a"]],
                    "truncated": True,
                },
                {
                    "entity": "t2",
                    "columns": ["id", "name"],
                    "rows": [[1, "a"]],
                    "truncated": True,
                },
            ]
        },
    }


def test_one_entity_failing_keeps_the_others_and_hides_the_secret(
    make_explorer, tmp_path
):
    answer = make_explorer().sample(request(tmp_path / "a", "bad", "good"))
    samples = answer.json()["result"]["samples"]
    assert samples[0] == {
        "entity": "bad",
        "error": "RuntimeError: cannot open ***",
        "code": "entity_failed",
    }
    assert samples[1]["rows"] == [[1, "a"], [2, "b"]]


def test_a_connector_without_an_explorer_is_unsupported(make_explorer, tmp_path):
    write_scenario(tmp_path / "a", unsupported=True)
    answer = make_explorer().sample(request(tmp_path / "a"))
    assert answer.json() == {"status": "succeeded", "result": {"supported": False}}


def test_an_invalid_sample_is_refused_without_echoing_its_secrets(
    make_explorer, tmp_path
):
    body = request(tmp_path / "a")
    del body["entities"]
    body["secrets"].append({"key": "SECRET_CONN__OTHER", "value": 1234567})
    answer = make_explorer().sample(body)
    assert answer.status_code == 422
    assert str(tmp_path / "a") not in answer.text
    assert "1234567" not in answer.text


def test_a_sample_of_more_rows_than_the_cap_is_refused(make_explorer, tmp_path):
    answer = make_explorer().sample(request(tmp_path / "a", limit=MAX_SAMPLE_ROWS + 1))
    assert answer.status_code == 422
    assert answer.json()["detail"][0]["loc"] == ["limit"]
    assert not (tmp_path / "a" / CALLED).exists()


def test_a_sample_past_the_concurrency_limit_is_answered_busy(make_explorer, tmp_path):
    service = make_explorer(max_concurrent_samples=1)
    first, answers = in_thread(lambda: service.sample(request(tmp_path / "a", "wait")))
    assert entered(tmp_path / "a")
    busy = service.sample(request(tmp_path / "b"))
    assert busy.status_code == 429
    assert busy.headers["Retry-After"] == "1"
    (tmp_path / "a" / RELEASE).touch()
    first.join(WAIT_SECONDS)
    assert answers[0].status_code == 200
    assert service.sample(request(tmp_path / "c")).status_code == 200


def test_a_sample_past_its_timeout_is_a_timed_out_outcome_and_its_worker_killed(
    make_explorer, tmp_path
):
    write_scenario(tmp_path / "a", resolve="hang")
    service = make_explorer()
    before = sampled_pid(service, tmp_path / "pid")
    answer = service.sample(request(tmp_path / "a", timeout=SHORT_TIMEOUT, grace=0))
    assert answer.status_code == 200
    outcome = answer.json()
    assert outcome["status"] == "timeout"
    assert outcome["error"]["code"] == "timeout"
    assert sampled_pid(service, tmp_path / "pid") != before


def test_a_call_past_its_deadline_is_killed_while_another_in_flight_completes(
    make_explorer, tmp_path
):
    service = make_explorer(max_concurrent_samples=2)
    waiting, answers = in_thread(
        lambda: service.sample(request(tmp_path / "a", "wait"))
    )
    assert entered(tmp_path / "a")
    warmed(service.service.samples)
    write_scenario(tmp_path / "b", connect="hang")
    hung = service.check(call(tmp_path / "b", timeout=HANG_TIMEOUT, grace=0))
    assert hung.json()["status"] == "timeout"
    (tmp_path / "a" / RELEASE).touch()
    waiting.join(WAIT_SECONDS)
    assert answers[0].status_code == 200
    assert answers[0].json()["result"]["samples"][0]["rows"] == [[1, "a"], [2, "b"]]


def test_concurrent_samples_see_only_their_own_secrets(make_explorer, tmp_path):
    first, second = tmp_path / "first", tmp_path / "second"
    first.mkdir()
    second.mkdir()
    service = make_explorer()
    one, first_answers = in_thread(lambda: service.sample(request(first, "rendezvous")))
    two, second_answers = in_thread(
        lambda: service.sample(request(second, "rendezvous"))
    )
    one.join(WAIT_SECONDS)
    two.join(WAIT_SECONDS)
    first_sample = first_answers[0].json()["result"]["samples"][0]
    second_sample = second_answers[0].json()["result"]["samples"][0]
    assert first_sample == {
        "entity": "rendezvous",
        "error": f"RuntimeError: mine=*** other={second}",
        "code": "entity_failed",
    }
    assert second_sample == {
        "entity": "rendezvous",
        "error": f"RuntimeError: mine=*** other={first}",
        "code": "entity_failed",
    }


def test_no_secret_reaches_a_workers_environment_or_arguments(
    make_explorer, monkeypatch, tmp_path
):
    monkeypatch.setenv(TOKEN_VARIABLE, TOKEN)
    arguments = build_command_parser().parse([
        "--listen-port",
        "2470",
        "--service-token",
        f"env:{TOKEN_VARIABLE}",
    ])
    service = make_explorer(settings=ConnectionExplorerRunner(arguments).settings())
    answer = service.sample(request(tmp_path / "a", "env"))
    [[in_environment, in_arguments]] = answer.json()["result"]["samples"][0]["rows"]
    assert in_environment is False
    assert in_arguments is False


def test_an_entity_read_past_the_timeout_is_out_of_time_and_its_worker_replaced(
    make_explorer, tmp_path
):
    service = make_explorer()
    before = sampled_pid(service, tmp_path / "pid")
    answer = service.sample(
        request(tmp_path / "a", "hang", timeout=SHORT_TIMEOUT, grace=WAIT_SECONDS)
    )
    assert answer.json() == {
        "status": "succeeded",
        "result": {
            "samples": [
                {
                    "entity": "hang",
                    "error": "not sampled: out of time",
                    "code": "out_of_time",
                }
            ]
        },
    }
    assert sampled_pid(service, tmp_path / "pid") != before


def test_a_hanging_entity_leaves_time_for_the_entities_after_it(
    make_explorer, tmp_path
):
    answer = make_explorer().sample(
        request(tmp_path / "a", "hang", "t2", timeout=HANG_TIMEOUT, grace=WAIT_SECONDS)
    )
    hang, t2 = answer.json()["result"]["samples"]
    assert hang["code"] == "out_of_time"
    assert t2["rows"] == [[1, "a"], [2, "b"]]


def test_a_sample_without_the_service_token_is_refused_before_its_body_is_read(
    make_explorer,
):
    answer = make_explorer().client.post(
        "/sample", content=b"not json", headers={"Content-Type": "application/json"}
    )
    assert answer.status_code == 401


def test_a_check_answers_ok(make_explorer, tmp_path):
    answer = make_explorer().check(call(tmp_path / "a"))
    assert answer.status_code == 200
    assert answer.json() == {"status": "succeeded", "result": {"ok": True}}


def test_a_failing_check_answers_not_ok_without_the_secret(make_explorer, tmp_path):
    write_scenario(tmp_path / "a", connect="raise")
    answer = make_explorer().check(call(tmp_path / "a"))
    assert answer.json() == {
        "status": "succeeded",
        "result": {"ok": False, "error": "RuntimeError: cannot open ***"},
    }


def test_a_worker_dying_mid_call_fails_that_call_and_the_next_succeeds(
    make_explorer, tmp_path
):
    service = make_explorer()
    write_scenario(tmp_path / "a", connect="exit")
    died = service.check(call(tmp_path / "a"))
    assert died.status_code == 200
    assert died.json()["status"] == "failed"
    assert died.json()["error"]["code"] == "worker_died"
    assert "exited with code 3" in died.json()["error"]["message"]
    again = service.check(call(tmp_path / "b"))
    assert again.json()["status"] == "succeeded"


def test_a_check_and_sample_worker_is_kept(make_explorer, tmp_path):
    service = make_explorer()
    assert sampled_pid(service, tmp_path / "a") == sampled_pid(service, tmp_path / "a")


def test_a_connector_without_an_explorer_is_unsupported_for_a_check(
    make_explorer, tmp_path
):
    write_scenario(tmp_path / "a", unsupported=True)
    answer = make_explorer().check(call(tmp_path / "a"))
    assert answer.json() == {"status": "succeeded", "result": {"supported": False}}


def test_a_check_past_its_timeout_is_a_timed_out_outcome_and_its_worker_killed(
    make_explorer, tmp_path
):
    write_scenario(tmp_path / "a", connect="hang")
    service = make_explorer()
    [taken] = warmed(service.service.samples)
    answer = service.check(call(tmp_path / "a", timeout=HANG_TIMEOUT, grace=0))
    assert answer.status_code == 200
    assert answer.json()["status"] == "timeout"
    assert answer.json()["error"]["code"] == "timeout"
    assert not taken.process.is_alive()
    assert service.check(call(tmp_path / "b")).json()["status"] == "succeeded"


def test_a_check_counts_against_the_sample_limit(make_explorer, tmp_path):
    service = make_explorer(max_concurrent_samples=1)
    first, answers = in_thread(lambda: service.sample(request(tmp_path / "a", "wait")))
    assert entered(tmp_path / "a")
    busy = service.check(call(tmp_path / "b"))
    assert busy.status_code == 429
    assert busy.headers["Retry-After"] == "1"
    assert "checks" in busy.json()["detail"]
    (tmp_path / "a" / RELEASE).touch()
    first.join(WAIT_SECONDS)
    assert answers[0].status_code == 200


def test_stopping_answers_unavailable_and_leaves_no_worker_behind(
    make_explorer, tmp_path
):
    service = make_explorer(max_concurrent_samples=2)
    assert service.check(call(tmp_path / "m")).status_code == 200
    waiting, answers = in_thread(
        lambda: service.sample(request(tmp_path / "a", "wait"))
    )
    assert entered(tmp_path / "a")
    started = all_workers(service.service)
    assert started
    service.service.shutdown()
    waiting.join(WAIT_SECONDS)
    assert answers[0].status_code == 503
    assert service.client.get("/health").status_code == 503
    assert service.check(call(tmp_path / "b")).status_code == 503
    assert all_workers(service.service) == []
    assert not any(each.process.is_alive() for each in started)
    pids = {each.process.pid for each in started}
    assert not pids & {child.pid for child in multiprocessing.active_children()}


def test_a_sample_in_flight_when_the_server_stops_answers_stopping(tmp_path):
    service = ExplorerService(settings_of(), prepare=fakes.install)
    server = explorer_server(service, "127.0.0.1", 0)
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.bind(("127.0.0.1", 0))
    listener.listen()
    port = listener.getsockname()[1]
    serving = threading.Thread(
        target=server.run, kwargs={"sockets": [listener]}, daemon=True
    )
    serving.start()
    try:
        assert eventually(lambda: server.started)
        waiting, answers = in_thread(
            lambda: httpx.post(
                f"http://127.0.0.1:{port}/sample",
                json=request(tmp_path / "a", "wait"),
                headers=AUTHORIZATION,
                timeout=WAIT_SECONDS,
            )
        )
        assert entered(tmp_path / "a")
        server.should_exit = True
        waiting.join(WAIT_SECONDS)
        serving.join(WAIT_SECONDS)
        assert answers[0].status_code == 503
        assert answers[0].json() == {"detail": "The explorer is stopping."}
    finally:
        server.should_exit = True
        serving.join(WAIT_SECONDS)
        service.shutdown()
        listener.close()


def test_closing_the_service_stops_every_worker(make_explorer, tmp_path):
    service = make_explorer()
    assert service.check(call(tmp_path / "a")).status_code == 200
    started = all_workers(service.service)
    assert started
    service.client.__exit__(None, None, None)
    assert not any(each.process.is_alive() for each in started)


def test_a_check_without_the_service_token_is_refused_before_its_body_is_read(
    make_explorer,
):
    answer = make_explorer().client.post(
        "/check",
        content=b"not json",
        headers={"Content-Type": "application/json", "Authorization": "Bearer x"},
    )
    assert answer.status_code == 401


def test_an_invalid_check_is_refused_without_echoing_its_secrets(
    make_explorer, tmp_path
):
    body = call(tmp_path / "a")
    del body["timeout_seconds"]
    body["secrets"].append({"key": "SECRET_CONN__OTHER", "value": 1234567})
    answer = make_explorer().check(body)
    assert answer.status_code == 422
    assert str(tmp_path / "a") not in answer.text
    assert "1234567" not in answer.text


def test_there_is_no_metadata_route(make_explorer, tmp_path):
    answer = make_explorer().post("/metadata", call(tmp_path / "a"))
    assert answer.status_code in (404, 405)


@pytest.mark.skipif(sys.platform == "win32", reason="SIGTERM is POSIX-only")
def test_a_worker_ignores_sigterm_so_pod_stop_waits_for_service_shutdown(
    make_explorer, tmp_path
):
    service = make_explorer()
    pid = sampled_pid(service, tmp_path / "a")
    os.kill(pid, signal.SIGTERM)
    assert sampled_pid(service, tmp_path / "b") == pid
