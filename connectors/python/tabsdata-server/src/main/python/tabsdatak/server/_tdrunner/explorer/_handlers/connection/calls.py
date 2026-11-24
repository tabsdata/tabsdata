#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

from abc import abstractmethod
from typing import Any, ClassVar

from pydantic import BaseModel, ConfigDict, Field

from tabsdatak.common._json_serde import KeyValue
from tabsdatak.server._tdrunner.explorer._handlers.connection import timeout
from tabsdatak.server._tdrunner.explorer._handlers.connection.explorer import (
    MAX_SAMPLE_ROWS,
    ConnectionExplorer,
    Kind,
    Outcome,
)
from tabsdatak.server._tdrunner.explorer._handlers.connection.secrets import (
    LogScrubber,
    Scrubber,
)
from tabsdatak.server._tdrunner.function._commons.document.connection import (
    hydrated_connection,
)


class _Model(BaseModel):
    model_config = ConfigDict(extra="forbid")


class SecretValue(_Model):
    key: str
    value: str


class ExplorerCall(_Model):
    kind: ClassVar[Kind]
    connection: dict[str, Any]
    secrets: list[SecretValue]
    timeout_seconds: float = Field(gt=0)
    grace_seconds: float = Field(ge=0)

    def explorer(self) -> ConnectionExplorer:
        secrets = [
            KeyValue(key=secret.key, value=secret.value) for secret in self.secrets
        ]
        values = [secret.value for secret in self.secrets]
        return ConnectionExplorer(
            lambda: hydrated_connection(self.connection, secrets),
            Scrubber.of(values),
        )

    @abstractmethod
    def explore(self, explorer: ConnectionExplorer) -> Outcome: ...


class CheckRequest(ExplorerCall):
    kind: ClassVar[Kind] = Kind.CHECK

    def explore(self, explorer: ConnectionExplorer) -> Outcome:
        return explorer.check()


class MetadataRead(ExplorerCall):
    kind: ClassVar[Kind] = Kind.METADATA
    known_schema_hash: str | None = None
    max_entities: int = Field(gt=0)
    max_entities_bytes: int = Field(gt=0)

    def explore(self, explorer: ConnectionExplorer) -> Outcome:
        return explorer.metadata(
            self.max_entities,
            self.max_entities_bytes,
            self.known_schema_hash,
        )


class SampleRequest(ExplorerCall):
    kind: ClassVar[Kind] = Kind.SAMPLE
    entities: list[dict[str, Any]] = Field(min_length=1)
    limit: int = Field(gt=0, le=MAX_SAMPLE_ROWS)
    max_bytes: int = Field(gt=0)

    def explore(self, explorer: ConnectionExplorer) -> Outcome:
        return explorer.sample(
            self.entities, self.limit, self.timeout_seconds, self.max_bytes
        )


def explore(call: ExplorerCall, logs: LogScrubber) -> Outcome:
    explorer = call.explorer()
    with logs.masking(explorer.scrubber, keep_if=timeout.left_behind.is_set):
        return call.explore(explorer)
