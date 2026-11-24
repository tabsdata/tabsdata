#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

import json
import threading
from pathlib import Path

import pytest

from tabsdatak.common._catalog import schema_fingerprint
from tabsdatak.conn.localfile import LocalFileSrcConn
from tabsdatak.conn.localfile._explorer import LocalFileExplorer
from tabsdatak.server._tdrunner.function._commons.document.connection import (
    hydrated_connection,
)
from tabsdatak.server._tdrunner.explorer._handlers.connection import explorer
from tabsdatak.server._tdrunner.explorer._handlers.connection.explorer import (
    OUT_OF_TIME,
    ConnectionExplorer,
    json_safe,
    reported_failure,
)
from tabsdatak.server._tdrunner.explorer._handlers.connection.secrets import Scrubber
from tabsdatak.server._tdrunner.explorer._handlers.connection.timeout import (
    EntityTimeout,
    left_behind,
)

pytestmark = [pytest.mark.unit, pytest.mark.tabsdatak]

TIMEOUT = 30
MAX_ENTITIES = 20_000
MAX_BYTES = 64 * 1024 * 1024
WAIT_SECONDS = 30


def connection_explorer(base_path: Path, *secrets: str) -> ConnectionExplorer:
    return ConnectionExplorer(
        lambda: LocalFileSrcConn(base_path=str(base_path)), Scrubber.of(secrets)
    )


def metadata(
    base_path: Path,
    max_entities: int = MAX_ENTITIES,
    max_bytes: int = MAX_BYTES,
    known_schema_hash: str | None = None,
) -> dict:
    return connection_explorer(base_path).metadata(
        max_entities, max_bytes, known_schema_hash
    )


def entity_docs(base_path: Path) -> list[dict]:
    return [entity["doc"] for entity in metadata(base_path)["result"]["entities"]]


@pytest.fixture
def data_dir(tmp_path: Path) -> Path:
    base = tmp_path / "data"
    (base / "sales").mkdir(parents=True)
    (base / "sales" / "orders.csv").write_text(
        "id,total\n1,10\n2,20\n3,30\n", encoding="utf-8"
    )
    (base / "accounts.csv").write_text("id,name\n1,Acme\n", encoding="utf-8")
    return base


@pytest.fixture
def gate():
    opened = threading.Event()
    yield opened
    opened.set()


def test_check_succeeds_against_a_reachable_connection(data_dir):
    outcome = connection_explorer(data_dir).check()
    assert outcome == {"status": "succeeded", "result": {"ok": True}}


def test_a_refused_check_is_a_succeeded_call_reporting_not_ok(tmp_path):
    outcome = connection_explorer(tmp_path / "missing").check()
    assert outcome["status"] == "succeeded"
    assert outcome["result"]["ok"] is False
    assert "NotADirectoryError" in outcome["result"]["error"]


def test_metadata_returns_the_entity_rows_and_the_catalog_fingerprint(data_dir):
    outcome = metadata(data_dir)
    assert outcome["status"] == "succeeded"
    result = outcome["result"]
    fqns = [entity["fqn"] for entity in result["entities"]]
    assert fqns == sorted(fqns) and len(fqns) == 2
    assert result["entity_count"] == 2
    assert result["truncated"] is False
    row = result["entities"][0]
    assert row["entity_kind"] == "prefix"
    assert row["field_names"] == "id name"
    assert row["field_count"] == 2
    assert row["doc"]["fqn"] == row["fqn"]
    assert [column["name"] for column in row["doc"]["columns"]] == ["id", "name"]
    entities = LocalFileExplorer().metadata(LocalFileSrcConn(base_path=str(data_dir)))
    assert result["schema_hash"] == schema_fingerprint(entities)


def test_metadata_past_the_entity_cap_keeps_the_first_by_fqn(data_dir):
    full = metadata(data_dir)["result"]
    capped = metadata(data_dir, max_entities=1)["result"]
    assert capped["truncated"] is True
    assert capped["entity_count"] == 1
    assert capped["entities"] == full["entities"][:1]
    assert capped["schema_hash"] != full["schema_hash"]


def test_metadata_past_the_byte_budget_keeps_the_first_by_fqn(data_dir):
    full = metadata(data_dir)["result"]
    first = full["entities"][0]
    budget = len(json.dumps(first).encode("utf-8")) + 1
    capped = metadata(data_dir, max_bytes=budget)["result"]
    assert capped["entities"] == [first]
    assert capped["entity_count"] == 1
    assert capped["truncated"] is True
    assert capped["schema_hash"] != full["schema_hash"]


def test_non_finite_floats_become_strings_and_the_outcome_is_strict_json():
    safe = json_safe([
        [float("nan"), float("inf"), -float("inf"), 1.5, {"x": float("nan")}]
    ])
    assert safe == [["nan", "inf", "-inf", 1.5, {"x": "nan"}]]
    json.dumps(safe, allow_nan=False)


def test_sample_reads_rows_of_a_catalog_entity(data_dir):
    orders = next(
        doc for doc in entity_docs(data_dir) if doc["fqn"].endswith("orders.csv")
    )
    outcome = connection_explorer(data_dir).sample([orders], 2, TIMEOUT, MAX_BYTES)
    assert outcome["status"] == "succeeded"
    [sample] = outcome["result"]["samples"]
    assert sample["entity"] == orders["fqn"]
    assert sample["columns"] == ["id", "total"]
    assert len(sample["rows"]) == 2


def test_a_sample_of_several_entities_keeps_each_sample_and_each_failure(
    data_dir,
):
    docs = entity_docs(data_dir)
    gone = {**docs[0], "fqn": "file:///gone/x.csv", "prefix": str(data_dir / "gone")}
    outcome = connection_explorer(data_dir).sample([*docs, gone], 1, TIMEOUT, MAX_BYTES)
    assert outcome["status"] == "succeeded"
    samples = outcome["result"]["samples"]
    assert [sample["entity"] for sample in samples[:2]] == [doc["fqn"] for doc in docs]
    assert all(len(sample["rows"]) == 1 for sample in samples[:2])
    assert "error" in samples[2] and "rows" not in samples[2]


def test_several_samples_over_the_byte_cap_lose_rows_from_the_largest(data_dir):
    docs = entity_docs(data_dir)
    full = connection_explorer(data_dir).sample(docs, 3, TIMEOUT, MAX_BYTES)["result"][
        "samples"
    ]
    cap = len(json.dumps(full)) - 1
    samples = connection_explorer(data_dir).sample(docs, 3, TIMEOUT, cap)["result"][
        "samples"
    ]
    assert len(json.dumps(samples)) <= cap
    largest = max(
        range(len(full)), key=lambda index: len(json.dumps(full[index]["rows"]))
    )
    assert samples[largest]["truncated"] is True
    assert len(samples[largest]["rows"]) == len(full[largest]["rows"]) - 1


class FakeEntity:
    name: str

    def __init__(self, name: str) -> None:
        self.name = name

    def fqn(self) -> str:
        return self.name

    @classmethod
    def from_dict(cls, doc, meta_model) -> FakeEntity:
        return cls(doc["fqn"])


class FakeExplorer:
    meta_model = None
    entity_type = FakeEntity
    behaviour = None

    def check_connect(self, conn):
        return type(self).behaviour()

    def metadata(self, conn):
        return type(self).behaviour()

    def data(self, conn, entity, limit):
        return type(self).behaviour()


@pytest.fixture
def fake_explorer(monkeypatch):
    monkeypatch.setattr(explorer, "explorer_for_conn", lambda conn: FakeExplorer)
    return FakeExplorer


def test_a_connector_without_an_explorer_is_unsupported(data_dir, monkeypatch):
    monkeypatch.setattr(explorer, "explorer_for_conn", lambda conn: None)
    outcome = metadata(data_dir)
    assert outcome["status"] == "succeeded"
    assert outcome["result"] == {"supported": False}


@pytest.fixture
def fresh_process():
    left_behind.clear()
    yield
    left_behind.clear()


def test_an_entity_read_past_the_budget_is_out_of_time_and_left_behind(
    data_dir, fake_explorer, gate, fresh_process
):
    fake_explorer.behaviour = lambda: gate.wait(WAIT_SECONDS)
    outcome = connection_explorer(data_dir).sample(
        [{"fqn": "t1"}, {"fqn": "t2"}], 1, 0.05, MAX_BYTES
    )
    assert outcome == {
        "status": "succeeded",
        "result": {
            "samples": [
                {"entity": "t1", "error": OUT_OF_TIME, "code": "out_of_time"},
                {"entity": "t2", "error": OUT_OF_TIME, "code": "out_of_time"},
            ]
        },
    }
    assert left_behind.is_set()


class Slow(Exception):
    pass


class RowsByName(FakeExplorer):
    def data(self, conn, entity, limit):
        if entity.name == "slow":
            raise Slow()
        if entity.name == "wide":
            return [{"cell": "w" * 1000} for _ in range(5)]
        return [{"id": index} for index in range(limit)]


class Clock:
    now: float = 0.0

    def monotonic(self) -> float:
        return self.now


@pytest.fixture
def rows_by_name(monkeypatch):
    monkeypatch.setattr(explorer, "explorer_for_conn", lambda conn: RowsByName)


def test_a_slow_entity_leaves_the_entities_after_it_half_the_budget(
    data_dir, rows_by_name, monkeypatch
):
    clock = Clock()
    budgets: list[float] = []

    def call_with_timeout(call, timeout):
        budgets.append(timeout)
        try:
            return call()
        except Slow:
            clock.now += timeout
            raise EntityTimeout() from None

    monkeypatch.setattr(explorer, "time", clock)
    monkeypatch.setattr(explorer, "call_with_timeout", call_with_timeout)
    outcome = connection_explorer(data_dir).sample(
        [{"fqn": "slow"}, {"fqn": "a"}, {"fqn": "b"}], 2, 32, MAX_BYTES
    )
    assert budgets == [16, 8, 16]
    slow, a, b = outcome["result"]["samples"]
    assert slow["code"] == "out_of_time"
    assert a["rows"] == [[0], [1]]
    assert b["rows"] == [[0], [1]]


def test_several_samples_over_the_byte_cap_lose_rows_from_the_widest(
    data_dir, rows_by_name
):
    docs = [{"fqn": "narrow"}, {"fqn": "wide"}]
    full = connection_explorer(data_dir).sample(docs, 5, TIMEOUT, MAX_BYTES)["result"][
        "samples"
    ]
    cap = len(json.dumps(full)) - 1500
    narrow, wide = connection_explorer(data_dir).sample(docs, 5, TIMEOUT, cap)[
        "result"
    ]["samples"]
    assert len(json.dumps([narrow, wide])) <= cap
    assert narrow == full[0]
    assert len(wide["rows"]) == 3
    assert wide["truncated"] is True


def test_a_sample_over_the_byte_cap_keeps_the_rows_that_fit_exactly():
    wide = {"fqn": "wide"}
    full = explorer.sample_one(RowsByName(), None, TIMEOUT, wide, 5, MAX_BYTES)
    cap = len(json.dumps(full["rows"][:3]))
    cut = explorer.sample_one(RowsByName(), None, TIMEOUT, wide, 5, cap)
    assert cut["rows"] == full["rows"][:3]
    assert cut["truncated"] is True


def test_a_failed_call_is_reported_without_the_connection_secrets(
    data_dir, fake_explorer
):
    def fail():
        raise RuntimeError("login failed for password hunter2-s3cret")

    fake_explorer.behaviour = fail
    outcome = connection_explorer(data_dir, "hunter2-s3cret").metadata(
        MAX_ENTITIES, MAX_BYTES, None
    )
    assert outcome["status"] == "failed"
    assert outcome["error"]["code"] == "metadata_failed"
    assert "hunter2-s3cret" not in outcome["error"]["message"]
    assert "***" in outcome["error"]["message"]


def test_an_unbuildable_connection_fails_the_call():
    outcome = ConnectionExplorer(
        lambda: hydrated_connection({"kind": "nonsense"}, []), Scrubber.of([])
    ).check()
    assert outcome["status"] == "failed"
    assert outcome["error"]["code"] == "check_failed"


def test_source_data_and_entity_names_are_not_scrubbed(data_dir):
    (data_dir / "postgres_world.csv").write_text(
        "note\npostgres user row\n", encoding="utf-8"
    )
    meta = connection_explorer(data_dir, "postgres").metadata(
        MAX_ENTITIES, MAX_BYTES, None
    )
    doc = next(
        entity["doc"]
        for entity in meta["result"]["entities"]
        if entity["fqn"].endswith("postgres_world.csv")
    )
    outcome = connection_explorer(data_dir, "postgres").sample(
        [doc], 1, TIMEOUT, MAX_BYTES
    )
    assert outcome["status"] == "succeeded"
    assert outcome["result"]["samples"][0]["rows"] == [["postgres user row"]]


def test_sample_of_an_empty_table_returns_its_catalog_columns(data_dir):
    (data_dir / "empty.csv").write_text("id,amount\n", encoding="utf-8")
    empty = next(
        doc for doc in entity_docs(data_dir) if doc["fqn"].endswith("empty.csv")
    )
    outcome = connection_explorer(data_dir).sample([empty], 5, TIMEOUT, MAX_BYTES)
    assert outcome["status"] == "succeeded"
    [sample] = outcome["result"]["samples"]
    assert sample["columns"] == ["id", "amount"]
    assert sample["rows"] == []
    assert sample["truncated"] is False


def test_a_sample_of_fewer_rows_than_the_entity_holds_is_truncated(data_dir):
    (data_dir / "three.csv").write_text("id\n1\n2\n3\n", encoding="utf-8")
    three = next(
        doc for doc in entity_docs(data_dir) if doc["fqn"].endswith("three.csv")
    )
    explorer = connection_explorer(data_dir)
    [cut] = explorer.sample([three], 2, TIMEOUT, MAX_BYTES)["result"]["samples"]
    assert cut["rows"] == [["1"], ["2"]]
    assert cut["truncated"] is True
    [whole] = explorer.sample([three], 3, TIMEOUT, MAX_BYTES)["result"]["samples"]
    assert len(whole["rows"]) == 3
    assert whole["truncated"] is False


def test_sample_columns_ignore_keys_only_in_the_lookahead_row(data_dir, fake_explorer):
    fake_explorer.behaviour = lambda: [{"id": 1}, {"id": 2}, {"id": 3, "extra": "x"}]
    [sample] = connection_explorer(data_dir).sample(
        [{"fqn": "t1"}], 2, TIMEOUT, MAX_BYTES
    )["result"]["samples"]
    assert sample["columns"] == ["id"]
    assert sample["rows"] == [[1], [2]]
    assert sample["truncated"] is True


def test_metadata_with_the_known_fingerprint_sends_no_entities(data_dir):
    full = metadata(data_dir)["result"]
    outcome = metadata(data_dir, known_schema_hash=full["schema_hash"])
    assert outcome == {
        "status": "succeeded",
        "result": {
            "schema_hash": full["schema_hash"],
            "unchanged": True,
            "truncated": False,
        },
    }


def test_the_fingerprint_covers_only_the_entities_kept(data_dir):
    capped = metadata(data_dir, max_entities=1)["result"]
    again = metadata(data_dir, max_entities=1, known_schema_hash=capped["schema_hash"])[
        "result"
    ]
    assert again == {
        "schema_hash": capped["schema_hash"],
        "unchanged": True,
        "truncated": True,
    }
    raised = metadata(data_dir, known_schema_hash=capped["schema_hash"])["result"]
    assert raised["entity_count"] == 2
    assert raised["truncated"] is False


def test_metadata_with_another_fingerprint_sends_the_entities(data_dir):
    outcome = metadata(data_dir, known_schema_hash="stale")
    assert outcome["status"] == "succeeded"
    assert "unchanged" not in outcome["result"]
    assert outcome["result"]["entity_count"] == 2


def test_a_call_that_ran_reports_the_failure_its_result_holds():
    assert reported_failure({"status": "succeeded", "result": {"ok": True}}) is None
    assert (
        reported_failure({"status": "succeeded", "result": {"ok": False, "error": "x"}})
        == "x"
    )
    sampled = {
        "status": "succeeded",
        "result": {
            "samples": [{"entity": "a", "rows": []}, {"entity": "b", "error": "y"}]
        },
    }
    assert reported_failure(sampled) == "b: y"
    assert reported_failure({"status": "failed", "error": {"message": "z"}}) is None
