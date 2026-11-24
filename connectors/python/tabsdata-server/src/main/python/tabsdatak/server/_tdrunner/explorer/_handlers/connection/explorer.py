#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

import json
import logging
import math
import time
from collections.abc import Callable
from enum import StrEnum
from typing import Any

from tabsdatak._connectors import explorer_for_conn
from tabsdatak.common._catalog import schema_fingerprint
from tabsdatak.server._tdrunner.explorer._handlers.connection.secrets import Scrubber
from tabsdatak.server._tdrunner.explorer._handlers.connection.timeout import (
    EntityTimeout,
    call_with_timeout,
)
from tabsdatak.spi import Conn, Entity, Explorer

logger = logging.getLogger(__name__)

STATUS_SUCCEEDED = "succeeded"
STATUS_FAILED = "failed"
STATUS_TIMEOUT = "timeout"

MAX_SAMPLE_ROWS = 100
OUT_OF_TIME = "not sampled: out of time"
OUT_OF_TIME_CODE = "out_of_time"
ENTITY_FAILED = "entity_failed"
ENCODING = "utf-8"
SEPARATOR = ", "

Outcome = dict[str, Any]


class Kind(StrEnum):
    CHECK = "check"
    METADATA = "metadata"
    SAMPLE = "sample"


class ConnectionExplorer:
    load: Callable[[], Conn]
    scrubber: Scrubber

    def __init__(self, load: Callable[[], Conn], scrubber: Scrubber) -> None:
        self.load = load
        self.scrubber = scrubber

    def check(self) -> Outcome:
        return self.explore(
            Kind.CHECK,
            lambda explorer, conn: check(explorer, conn, self.scrubber),
        )

    def metadata(
        self,
        max_entities: int,
        max_bytes: int,
        known_schema_hash: str | None,
    ) -> Outcome:
        return self.explore(
            Kind.METADATA,
            lambda explorer, conn: metadata(
                explorer, conn, max_entities, max_bytes, known_schema_hash
            ),
        )

    def sample(
        self,
        entity_docs: list[dict[str, Any]],
        limit: int,
        timeout: float,
        max_bytes: int,
    ) -> Outcome:
        return self.explore(
            Kind.SAMPLE,
            lambda explorer, conn: sample_many(
                explorer,
                conn,
                timeout,
                entity_docs,
                limit,
                max_bytes,
                self.scrubber,
            ),
        )

    def explore(
        self,
        kind: Kind,
        call: Callable[[Explorer, Conn], dict[str, Any]],
    ) -> Outcome:
        def result() -> dict[str, Any]:
            conn = self.load()
            explorer_class = explorer_for_conn(conn)
            if explorer_class is None:
                return {"supported": False}
            return call(explorer_class(), conn)

        return self.outcome(kind, result)

    def outcome(self, kind: Kind, result: Callable[[], dict[str, Any]]) -> Outcome:
        describe = self.scrubber.describe
        try:
            value = result()
        except BaseException as error:  # noqa: BLE001 - reported scrubbed, never raised
            logger.error(f"The {kind.value} call failed: {describe(error)}")
            return {
                "status": STATUS_FAILED,
                "error": {"code": f"{kind.value}_failed", "message": describe(error)},
            }
        return {"status": STATUS_SUCCEEDED, "result": value}


def reported_failure(outcome: Outcome) -> str | None:
    """What a call that ran reports as failed: a check that could not
    connect, or a sample entity that could not be read."""
    result = outcome.get("result") or {}
    if result.get("ok") is False:
        return result.get("error")
    for sample in result.get("samples", ()):
        if "error" in sample:
            return f"{sample['entity']}: {sample['error']}"
    return None


def check(explorer: Explorer, conn: Conn, scrubber: Scrubber) -> dict[str, Any]:
    try:
        explorer.check_connect(conn)
    except Exception as error:
        return {"ok": False, "error": scrubber.describe(error)}
    return {"ok": True}


def entity_row(entity: Entity, entity_kind: str) -> dict[str, Any]:
    field_names = entity.field_names()
    return {
        "fqn": entity.fqn(),
        "entity_kind": entity_kind,
        "field_names": " ".join(name.lower() for name in field_names),
        "field_count": len(field_names),
        "doc": entity.to_dict(),
    }


def metadata(
    explorer: Explorer,
    conn: Conn,
    max_entities: int,
    max_bytes: int,
    known_schema_hash: str | None,
) -> dict[str, Any]:
    entities = explorer.metadata(conn) or []
    ordered = sorted(entities, key=lambda entity: entity.fqn())
    entity_kind = getattr(explorer.meta_model, "entity_level", "") or "entity"
    rows = []
    used = 0
    for entity in ordered[:max_entities]:
        row = json_safe(entity_row(entity, entity_kind))
        used += size(row) + 1
        if used > max_bytes:
            break
        rows.append(row)
    truncated = len(rows) < len(ordered)
    schema_hash = schema_fingerprint(ordered[: len(rows)])
    if schema_hash == known_schema_hash:
        return {"schema_hash": schema_hash, "unchanged": True, "truncated": truncated}
    return {
        "schema_hash": schema_hash,
        "entity_count": len(rows),
        "truncated": truncated,
        "entities": rows,
    }


def sample_many(
    explorer: Explorer,
    conn: Conn,
    timeout: float,
    entity_docs: list[dict[str, Any]],
    limit: int,
    max_bytes: int,
    scrubber: Scrubber,
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    samples = []
    last = len(entity_docs) - 1
    for index, doc in enumerate(entity_docs):
        left = deadline - time.monotonic()
        fqn = doc.get("fqn", "")
        if left <= 0:
            samples.append(entity_error(fqn, OUT_OF_TIME_CODE, OUT_OF_TIME))
            continue
        budget = left if index == last else left / 2
        try:
            entity_sample = sample_one(explorer, conn, budget, doc, limit, max_bytes)
        except EntityTimeout:
            entity_sample = entity_error(fqn, OUT_OF_TIME_CODE, OUT_OF_TIME)
        except Exception as error:  # noqa: BLE001 - one entity's failure stays its own
            entity_sample = entity_error(fqn, ENTITY_FAILED, scrubber.describe(error))
        if entity_sample.get("supported") is False:
            return {"supported": False}
        samples.append(entity_sample)
    trim(samples, max_bytes)
    return {"samples": samples}


def entity_error(fqn: str, code: str, message: str) -> dict[str, Any]:
    return {"entity": fqn, "error": message, "code": code}


def sample_one(
    explorer: Explorer,
    conn: Conn,
    timeout: float,
    doc: dict[str, Any],
    limit: int,
    max_bytes: int,
) -> dict[str, Any]:
    entity = explorer.entity_type.from_dict(doc, explorer.meta_model)
    records = call_with_timeout(lambda: explorer.data(conn, entity, limit + 1), timeout)
    if records is None:
        return {"supported": False}
    kept = records[:limit]
    columns: list[str] = []
    for record in kept:
        columns.extend(key for key in record if key not in columns)
    if not columns:
        columns = list(entity.field_names())
    rows = json_safe([[record.get(column) for column in columns] for record in kept])
    truncated = len(records) > limit
    over = size(rows) - max_bytes
    while rows and over > 0:
        over -= pop_row(rows)
        truncated = True
    return {
        "entity": entity.fqn(),
        "columns": columns,
        "rows": rows,
        "truncated": truncated,
    }


def trim(samples: list[dict[str, Any]], max_bytes: int) -> None:
    over = size(samples) - max_bytes
    loads = [
        [size(entity_sample["rows"]), entity_sample]
        for entity_sample in samples
        if entity_sample.get("rows")
    ]
    while over > 0 and loads:
        load = max(loads, key=lambda each: each[0])
        rows = load[1]["rows"]
        freed = pop_row(rows)
        load[1]["truncated"] = True
        load[0] -= freed
        over -= freed
        if not rows:
            loads.remove(load)


def pop_row(rows: list[Any]) -> int:
    row = rows.pop()
    return size(row) + (len(SEPARATOR) if rows else 0)


# The outcome is strict JSON: floats that are not finite travel as strings.
def finite(value: Any) -> Any:
    if isinstance(value, float) and not math.isfinite(value):
        return str(value)
    if isinstance(value, dict):
        return {key: finite(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [finite(item) for item in value]
    return value


def json_safe(value: Any) -> Any:
    return json.loads(json.dumps(finite(value), default=str, allow_nan=False))


def size(value: Any) -> int:
    return len(json.dumps(value).encode(ENCODING))
