#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path
from typing import Any

from tabsdatak.server._tdrunner.explorer._handlers.connection import explorer

# Explorer workers are other processes: they run these fakes, installed by
# `install`, and take what to do from the call itself, the scenario file in the
# connection's folder and the names of the entities sampled.
SCENARIO = "scenario.json"
CALLED = "called"
ENTERED = "entered"
RELEASE = "release"
TOKEN = "explorer-service-token"
WAIT_SECONDS = 60
HANG_SECONDS = 300
POLL_SECONDS = 0.01


def install() -> None:
    import tabsdatak.conn.localfile  # noqa: F401
    import tabsdatak.server._tdrunner.function._commons.document.connection  # noqa: F401

    explorer.explorer_for_conn = explorer_for_conn


def write_scenario(base: Path, **scenario: Any) -> None:
    base.mkdir(parents=True, exist_ok=True)
    (base / SCENARIO).write_text(json.dumps(scenario), encoding="utf-8")


def base_of(conn) -> Path:
    return Path(conn._base_path())


def scenario_of(conn) -> dict[str, Any]:
    path = base_of(conn) / SCENARIO
    if not path.exists():
        return {}
    return json.loads(path.read_text(encoding="utf-8"))


def explorer_for_conn(conn):
    scenario = scenario_of(conn)
    if scenario.get("resolve") == "hang":
        hang()
    return None if scenario.get("unsupported") else FakeExplorer


def hang() -> None:
    time.sleep(HANG_SECONDS)


def wait_for(path: Path) -> None:
    deadline = time.monotonic() + WAIT_SECONDS
    while not path.exists() and time.monotonic() < deadline:
        time.sleep(POLL_SECONDS)


def entered_and_released(base: Path) -> None:
    (base / ENTERED).touch()
    wait_for(base / RELEASE)


def act(conn, action: str) -> None:
    base = base_of(conn)
    if action == "raise":
        raise RuntimeError(f"cannot open {base}")
    if action == "hang":
        hang()
    if action == "exit":
        os._exit(3)
    if action == "wait":
        entered_and_released(base)


def found_in(text: str, values: list[str]) -> bool:
    return any(value in text for value in values)


def leaks(conn) -> dict[str, bool]:
    values = [str(base_of(conn)), TOKEN]
    environment = "\n".join(f"{key}={value}" for key, value in os.environ.items())
    arguments = "\n".join([*sys.argv, *sys.orig_argv])
    proc = Path("/proc/self")
    for name, into in (("environ", "environment"), ("cmdline", "arguments")):
        try:
            text = (proc / name).read_bytes().decode("utf-8", errors="replace")
        except (FileNotFoundError, PermissionError):
            continue
        if into == "environment":
            environment += text
        else:
            arguments += text
    return {
        "in_environment": found_in(environment, values),
        "in_arguments": found_in(arguments, values),
    }


def sibling_of(base: Path) -> Path:
    [other] = [path for path in base.parent.iterdir() if path != base]
    return other


class FakeEntity:
    name: str
    columns: list[str]

    def __init__(self, name: str, columns: list[str] | None = None) -> None:
        self.name = name
        self.columns = columns or ["id"]

    def fqn(self) -> str:
        return self.name

    def field_names(self) -> list[str]:
        return self.columns

    def to_dict(self) -> dict:
        return {"fqn": self.name, "columns": [{"name": c} for c in self.columns]}

    @classmethod
    def from_dict(cls, doc, meta_model) -> FakeEntity:
        return cls(doc["fqn"])


class FakeExplorer:
    meta_model = None
    entity_type = FakeEntity

    def check_connect(self, conn) -> None:
        (base_of(conn) / CALLED).touch()
        act(conn, scenario_of(conn).get("connect", "ok"))

    def metadata(self, conn) -> list[FakeEntity]:
        (base_of(conn) / CALLED).touch()
        entities = scenario_of(conn).get("entities", [{"fqn": "t1"}])
        if entities == "pid":
            return [FakeEntity(f"pid-{os.getpid()}")]
        if isinstance(entities, str):
            act(conn, entities)
            return [FakeEntity("t1")]
        return [FakeEntity(each["fqn"], each.get("columns")) for each in entities]

    def data(self, conn, entity, limit) -> list[dict]:
        base = base_of(conn)
        (base / CALLED).touch()
        name = entity.fqn()
        if name == "pid":
            return [{"pid": os.getpid()}]
        if name == "env":
            return [leaks(conn)]
        if name == "rendezvous":
            (base / ENTERED).touch()
            other = sibling_of(base)
            wait_for(other / ENTERED)
            raise RuntimeError(f"mine={base} other={other}")
        if name == "bad":
            act(conn, "raise")
        if name in ("hang", "exit", "wait"):
            act(conn, name)
        return [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}]
