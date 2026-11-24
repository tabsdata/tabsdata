#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

import json
import multiprocessing
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from tabsdatak.common._catalog import schema_fingerprint
from tabsdatak.server._tdrunner.explorer._handlers.connection.service import (
    ExplorerService,
    ExplorerSettings,
    create_app,
)
from tabsdatak.server._tdrunner.explorer._handlers.connection.sweep import (
    Claim,
    Reach,
    Sweep,
    Unavailable,
)
from tabsdatak.server._tdrunner.explorer._handlers.connection.worker import Prepare
from test_tabsdatak.server.test_tdrunner.test_explorer.test_handlers.test_connection import (  # noqa: E501
    fakes,
)
from test_tabsdatak.server.test_tdrunner.test_explorer.test_handlers.test_connection.apiserver import (  # noqa: E501
    DROP,
    STORE_WINDOW_SECONDS,
    FakeApiserver,
    due,
)
from test_tabsdatak.server.test_tdrunner.test_explorer.test_handlers.test_connection.fakes import (  # noqa: E501
    CALLED,
    ENTERED,
    RELEASE,
    TOKEN,
    FakeEntity,
    write_scenario,
)

pytestmark = [pytest.mark.unit, pytest.mark.tabsdatak]

INTERVAL = 0.05
HANG_TIMEOUT = 1.0
STORE_INTERVAL = 5.0
SECRET_NUMBER = 1234567


class Sweeping:
    service: ExplorerService
    client: TestClient | None

    def __init__(self, service: ExplorerService) -> None:
        self.service = service
        self.client = TestClient(create_app(service))
        self.client.__enter__()

    def close(self) -> None:
        if self.client is not None:
            self.client.__exit__(None, None, None)
            self.client = None


@pytest.fixture
def apiserver():
    fake = FakeApiserver()
    yield fake
    fake.close()


@pytest.fixture
def sweeping(apiserver):
    made: list[Sweeping] = []

    def make(
        max_concurrent_metadata: int = 2,
        prepare: Prepare | None = fakes.install,
    ) -> Sweeping:
        settings = ExplorerSettings(
            token=TOKEN,
            max_concurrent_samples=1,
            max_concurrent_metadata=max_concurrent_metadata,
            apiserver_url=apiserver.url,
            sweep_interval=INTERVAL,
        )
        service = ExplorerService(settings, prepare=prepare)
        made.append(Sweeping(service))
        return made[-1]

    yield make
    for each in made:
        each.close()


def entities(*described: FakeEntity) -> list[dict]:
    return [{"fqn": each.name, "columns": each.columns} for each in described]


def entered(base: Path, apiserver: FakeApiserver) -> bool:
    return apiserver.eventually((base / ENTERED).exists)


def test_a_due_read_is_stored_with_its_claim(sweeping, apiserver, tmp_path):
    described = [FakeEntity("t2", ["b", "a"]), FakeEntity("t1", ["id"])]
    write_scenario(tmp_path / "a", entities=entities(*described))
    apiserver.hand_out(due("conn-a", tmp_path / "a", claim=1747000000123))
    sweeping()
    stored = apiserver.stored_once("conn-a")
    assert stored.claim == "1747000000123"
    assert stored.authorization == f"Bearer {TOKEN}"
    assert stored.outcome() == {
        "status": "succeeded",
        "result": {
            "schema_hash": schema_fingerprint(described),
            "entity_count": 2,
            "truncated": False,
            "entities": [
                {
                    "fqn": "t1",
                    "entity_kind": "entity",
                    "field_names": "id",
                    "field_count": 1,
                    "doc": {"fqn": "t1", "columns": [{"name": "id"}]},
                },
                {
                    "fqn": "t2",
                    "entity_kind": "entity",
                    "field_names": "b a",
                    "field_count": 2,
                    "doc": {"fqn": "t2", "columns": [{"name": "b"}, {"name": "a"}]},
                },
            ],
        },
    }
    assert set(apiserver.authorizations) == {f"Bearer {TOKEN}"}


def test_with_nothing_due_the_sweep_asks_again(sweeping, apiserver, tmp_path):
    sweeping()
    assert apiserver.eventually(lambda: apiserver.asked >= 3)
    assert apiserver.stores == []
    apiserver.hand_out(due("conn-a", tmp_path / "a"))
    assert apiserver.stored_once("conn-a").outcome()["status"] == "succeeded"


def test_a_read_past_its_caps_keeps_the_first_entities_and_says_truncated(
    sweeping, apiserver, tmp_path
):
    described = [FakeEntity(name) for name in ("t3", "t1", "t2")]
    write_scenario(tmp_path / "a", entities=entities(*described))
    apiserver.hand_out(due("conn-a", tmp_path / "a", max_entities=2))
    sweeping()
    result = apiserver.stored_once("conn-a").outcome()["result"]
    assert [entity["fqn"] for entity in result["entities"]] == ["t1", "t2"]
    assert result["entity_count"] == 2
    assert result["truncated"] is True
    assert result["schema_hash"] == schema_fingerprint(described[1:])
    one = len(json.dumps(result["entities"][0]).encode("utf-8")) + 1
    write_scenario(tmp_path / "b", entities=entities(*described))
    apiserver.hand_out(due("conn-b", tmp_path / "b", max_entities_bytes=one))
    result = apiserver.stored_once("conn-b").outcome()["result"]
    assert [entity["fqn"] for entity in result["entities"]] == ["t1"]
    assert result["truncated"] is True


def test_a_read_with_the_known_fingerprint_is_stored_unchanged(
    sweeping, apiserver, tmp_path
):
    described = [FakeEntity(name) for name in ("t1", "t2")]
    write_scenario(tmp_path / "a", entities=entities(*described))
    known = schema_fingerprint(described)
    apiserver.hand_out(due("conn-a", tmp_path / "a", known_schema_hash=known))
    sweeping()
    assert apiserver.stored_once("conn-a").outcome() == {
        "status": "succeeded",
        "result": {"schema_hash": known, "unchanged": True, "truncated": False},
    }


def test_two_slots_run_two_reads_at_once_and_never_three(sweeping, apiserver, tmp_path):
    for name in ("a", "b", "c"):
        write_scenario(tmp_path / name, entities="wait")
    apiserver.hand_out(*(due(f"conn-{name}", tmp_path / name) for name in "abc"))
    sweep = sweeping(max_concurrent_metadata=2).service.sweep
    assert entered(tmp_path / "a", apiserver)
    assert entered(tmp_path / "b", apiserver)
    assert apiserver.asked == 2
    assert sweep.running == 2
    assert not (tmp_path / "c" / CALLED).exists()
    (tmp_path / "a" / RELEASE).touch()
    assert apiserver.stored_once("conn-a").outcome()["status"] == "succeeded"
    assert entered(tmp_path / "c", apiserver)
    (tmp_path / "b" / RELEASE).touch()
    (tmp_path / "c" / RELEASE).touch()
    assert apiserver.stored_once("conn-b").outcome()["status"] == "succeeded"
    assert apiserver.stored_once("conn-c").outcome()["status"] == "succeeded"


def test_a_hanging_read_is_killed_and_stored_as_timed_out(
    sweeping, apiserver, tmp_path
):
    write_scenario(tmp_path / "a", entities="hang")
    apiserver.hand_out(
        due("conn-a", tmp_path / "a", timeout_seconds=HANG_TIMEOUT, grace_seconds=0),
        due("conn-b", tmp_path / "b"),
    )
    sweeping(max_concurrent_metadata=1)
    outcome = apiserver.stored_once("conn-a").outcome()
    assert outcome["status"] == "timeout"
    assert outcome["error"]["code"] == "timeout"
    assert apiserver.stored_once("conn-b").outcome()["status"] == "succeeded"


def test_a_worker_dying_mid_read_is_stored_as_worker_died(
    sweeping, apiserver, tmp_path
):
    write_scenario(tmp_path / "a", entities="exit")
    apiserver.hand_out(due("conn-a", tmp_path / "a"), due("conn-b", tmp_path / "b"))
    sweeping(max_concurrent_metadata=1)
    outcome = apiserver.stored_once("conn-a").outcome()
    assert outcome["status"] == "failed"
    assert outcome["error"]["code"] == "worker_died"
    assert "exited with code 3" in outcome["error"]["message"]
    assert apiserver.stored_once("conn-b").outcome()["status"] == "succeeded"


def test_each_read_runs_in_a_new_worker(sweeping, apiserver, tmp_path):
    write_scenario(tmp_path / "a", entities="pid")
    apiserver.hand_out(due("conn-a", tmp_path / "a"), due("conn-b", tmp_path / "a"))
    sweeping(max_concurrent_metadata=1)
    first = apiserver.stored_once("conn-a").outcome()["result"]["entities"]
    second = apiserver.stored_once("conn-b").outcome()["result"]["entities"]
    assert first[0]["fqn"] != second[0]["fqn"]


def test_a_read_claimed_again_since_is_dropped_without_retry(
    sweeping, apiserver, tmp_path
):
    apiserver.store_answers["conn-a"] = [409, 200, 200]
    apiserver.hand_out(due("conn-a", tmp_path / "a"), due("conn-b", tmp_path / "b"))
    sweeping(max_concurrent_metadata=1)
    apiserver.stored_once("conn-b")
    assert len(apiserver.stored("conn-a")) == 1


class Clock:
    now: float

    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


class PassingStop:
    clock: Clock

    def __init__(self, clock: Clock) -> None:
        self.clock = clock

    def wait(self, seconds: float) -> bool:
        self.clock.now += seconds
        return False

    def is_set(self) -> bool:
        return False


class ScriptedStores:
    clock: Clock
    answers: list[int | str]
    takes: float
    sent: list[tuple[float, float]]

    def __init__(self, clock: Clock, answers: list[int | str], takes: float) -> None:
        self.clock = clock
        self.answers = answers
        self.takes = takes
        self.sent = []

    def store(self, claim: Claim, content: bytes, timeout: float) -> int:
        self.sent.append((self.clock.now, timeout))
        self.clock.now += self.takes
        answer = self.answers.pop(0) if self.answers else 500
        if answer == DROP:
            raise Unavailable(Reach.UNREACHABLE, "connection refused")
        return int(answer)


def store_in_window(answers: list[int | str], takes: float = 0.0) -> ScriptedStores:
    clock = Clock()
    stores = ScriptedStores(clock, answers, takes)
    sweep = Sweep(stores, lambda read: None, 1, STORE_INTERVAL, clock=clock)
    sweep.stop = PassingStop(clock)
    sweep.store(
        Claim(
            connection_id="conn-a", claim=1, store_window_seconds=STORE_WINDOW_SECONDS
        ),
        b"{}",
    )
    return stores


def test_a_failing_store_is_retried_within_its_window_then_dropped(caplog):
    stores = store_in_window([])
    for sent_at, timeout in stores.sent:
        assert 0 <= sent_at < STORE_WINDOW_SECONDS
        assert timeout == STORE_WINDOW_SECONDS - sent_at
    last_at, _ = stores.sent[-1]
    assert STORE_WINDOW_SECONDS - last_at <= STORE_INTERVAL
    assert f"after {len(stores.sent)} attempts" in caplog.text


def test_a_store_attempt_takes_at_most_the_time_left_in_the_window(caplog):
    stores = store_in_window([503, 503], takes=STORE_WINDOW_SECONDS * 2 / 3)
    [(_, first), (second_at, second)] = stores.sent
    assert first == STORE_WINDOW_SECONDS
    assert second == STORE_WINDOW_SECONDS - second_at
    assert "after 2 attempts" in caplog.text


def test_a_store_retried_within_its_window_is_stored(caplog):
    stores = store_in_window([DROP, 500, 429, 200])
    assert len(stores.sent) == 4
    assert "Dropped" not in caplog.text


def test_a_store_oversleeping_past_its_window_never_sends_a_non_positive_timeout(
    caplog,
):
    class OversleepingStop(PassingStop):
        def wait(self, seconds: float) -> bool:
            self.clock.now += seconds + 0.5
            return False

    clock = Clock()
    stores = ScriptedStores(
        clock, [503, 503], takes=STORE_WINDOW_SECONDS - STORE_INTERVAL - 0.1
    )
    sweep = Sweep(stores, lambda read: None, 1, STORE_INTERVAL, clock=clock)
    sweep.stop = OversleepingStop(clock)
    sweep.store(
        Claim(
            connection_id="conn-a", claim=1, store_window_seconds=STORE_WINDOW_SECONDS
        ),
        b"{}",
    )
    assert len(stores.sent) == 1
    assert all(timeout > 0 for _, timeout in stores.sent)
    assert "after 1 attempts" in caplog.text


@pytest.mark.parametrize(
    "failures",
    [[DROP, DROP, DROP], [401, 403, 401]],
    ids=["unreachable", "refused"],
)
def test_an_apiserver_failing_the_sweep_is_backed_off_and_reported_once(
    sweeping, apiserver, tmp_path, caplog, failures
):
    apiserver.next_due_answers = list(failures)
    apiserver.hand_out(due("conn-a", tmp_path / "a"))
    sweeping()
    assert apiserver.stored_once("conn-a").outcome()["status"] == "succeeded"
    assert apiserver.asked >= len(failures) + 1
    warnings = [
        record
        for record in caplog.records
        if record.getMessage().startswith("Cannot take schema reads")
    ]
    assert len(warnings) == 1
    assert "hands out schema reads again" in caplog.text


def test_no_secret_or_token_reaches_the_logs_or_the_stored_outcomes(
    sweeping, apiserver, tmp_path, caplog
):
    write_scenario(tmp_path / "a", entities="raise")
    invalid = due("conn-b", tmp_path / "b")
    invalid["secrets"].append({"key": "SECRET_CONN__OTHER", "value": SECRET_NUMBER})
    apiserver.store_answers["conn-a"] = [500, 200]
    apiserver.hand_out(due("conn-a", tmp_path / "a"), invalid)
    sweeping(max_concurrent_metadata=1)
    assert apiserver.eventually(lambda: len(apiserver.stored("conn-a")) == 2)
    failed = apiserver.stored("conn-a")[-1].outcome()
    assert failed["status"] == "failed"
    assert failed["error"]["message"] == "RuntimeError: cannot open ***"
    rejected = apiserver.stored_once("conn-b")
    assert rejected.outcome()["error"]["code"] == "invalid_call"
    for text in (caplog.text, rejected.body.decode("utf-8")):
        assert TOKEN not in text
        assert str(tmp_path) not in text
        assert str(SECRET_NUMBER) not in text


def test_shutting_down_stops_the_sweep_and_leaves_no_worker_behind(
    sweeping, apiserver, tmp_path
):
    write_scenario(tmp_path / "a", entities="wait")
    apiserver.hand_out(due("conn-a", tmp_path / "a"))
    running = sweeping()
    assert entered(tmp_path / "a", apiserver)
    sweep = running.service.sweep
    pool = running.service.metadata
    with pool.lock:
        started = [*pool.idle, *pool.busy]
    running.close()
    assert not sweep.coordinator.is_alive()
    assert sweep.readers == set()
    assert not any(each.process.is_alive() for each in started)
    pids = {each.process.pid for each in started}
    assert not pids & {child.pid for child in multiprocessing.active_children()}
    assert apiserver.stored("conn-a") == []


def test_without_an_apiserver_url_the_service_runs_no_sweep(apiserver):
    service = ExplorerService(
        ExplorerSettings(
            token=TOKEN, max_concurrent_samples=1, max_concurrent_metadata=1
        )
    )
    assert service.sweep is None
