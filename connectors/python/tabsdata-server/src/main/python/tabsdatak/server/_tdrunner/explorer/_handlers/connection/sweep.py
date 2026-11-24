#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

import http.client
import json
import logging
import threading
import time
import urllib.parse
from collections.abc import Callable
from dataclasses import dataclass
from enum import Enum
from http import HTTPStatus
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from tabsdatak.server._tdrunner.explorer._handlers.connection.calls import MetadataRead
from tabsdatak.server._tdrunner.explorer._handlers.connection.explorer import (
    STATUS_FAILED,
)
from tabsdatak.server._tdrunner.explorer._handlers.connection.worker import (
    Answer,
    Stopping,
)
from tabsdatak.server._tdrunner.function._commons.http.request import (
    HttpRequest,
    HttpRequestError,
    invoke,
)

logger = logging.getLogger(__name__)

API = "/api/v1/internal/connection-catalogs"
# Past the 60 s the apiserver's internal listener gives a call, so the explorer
# never hangs up on a next due read the apiserver may still claim.
NEXT_DUE_TIMEOUT_SECONDS = 75.0
MAX_BACKOFF_SECONDS = 60.0
JOIN_SECONDS = 5.0
INVALID_CALL = "invalid_call"

ENVELOPE_DATA = "data"


class Reach(Enum):
    AVAILABLE = "available"
    UNREACHABLE = "unreachable"
    REFUSED = "refused"
    FAILING = "failing"


class Unavailable(Exception):
    reach: Reach

    def __init__(self, reach: Reach, detail: str) -> None:
        super().__init__(detail)
        self.reach = reach


class Claim(BaseModel):
    model_config = ConfigDict(extra="ignore")
    connection_id: str
    claim: int
    store_window_seconds: float = Field(gt=0)


@dataclass(frozen=True)
class Due:
    claim: Claim
    read: MetadataRead | None
    problem: str | None = None


def due_of(data: dict[str, Any]) -> Due:
    try:
        claim = Claim.model_validate(data)
    except ValidationError as error:
        raise Unavailable(
            Reach.FAILING, f"the next due read has no claim: {problems(error)}"
        ) from None
    try:
        read = MetadataRead.model_validate({
            name: data[name] for name in MetadataRead.model_fields if name in data
        })
    except ValidationError as error:
        return Due(claim, None, problems(error))
    return Due(claim, read)


# Locations and messages only: the input carries the connection's secrets.
def problems(error: ValidationError) -> str:
    return "; ".join(
        f"{'.'.join(str(part) for part in problem['loc'])}: {problem['msg']}"
        for problem in error.errors(include_url=False, include_input=False)
    )


def invalid_call(problem: str) -> bytes:
    return Answer.of({
        "status": STATUS_FAILED,
        "error": {
            "code": INVALID_CALL,
            "message": f"The explorer cannot take the schema read: {problem}",
        },
    }).content


class Apiserver:
    url: str
    authorization: str

    def __init__(self, url: str, token: str) -> None:
        self.url = url.rstrip("/")
        self.authorization = f"Bearer {token}"

    def next_due(self) -> Due | None:
        status, body = self.send(
            "POST", f"{self.url}{API}/next-due", None, NEXT_DUE_TIMEOUT_SECONDS
        )
        if status in (HTTPStatus.UNAUTHORIZED, HTTPStatus.FORBIDDEN):
            raise Unavailable(
                Reach.REFUSED, f"the apiserver refused the explorer's token ({status})"
            )
        if status != HTTPStatus.OK:
            raise Unavailable(
                Reach.FAILING, f"the apiserver answered the next due read {status}"
            )
        try:
            data = json.loads(body)[ENVELOPE_DATA]
        except (ValueError, TypeError, KeyError):
            raise Unavailable(
                Reach.FAILING, "the apiserver's next due read is not its envelope"
            ) from None
        if data is None:
            return None
        if not isinstance(data, dict):
            raise Unavailable(Reach.FAILING, "the next due read is not an object")
        return due_of(data)

    def store(self, claim: Claim, content: bytes, timeout: float) -> int:
        connection = urllib.parse.quote(claim.connection_id, safe="")
        url = f"{self.url}{API}/{connection}/metadata?claim={claim.claim}"
        status, _ = self.send("PUT", url, content, timeout)
        return status

    def send(
        self, method: str, url: str, body: bytes | None, timeout: float
    ) -> tuple[int, bytes]:
        headers = {"Authorization": self.authorization}
        if body is not None:
            headers["Content-Type"] = "application/json"
        try:
            response = invoke(
                HttpRequest(url, method, headers), body=body, timeout=timeout
            )
        except HttpRequestError as error:
            raise Unavailable(Reach.UNREACHABLE, str(error)) from None
        except (OSError, http.client.HTTPException) as error:
            raise Unavailable(
                Reach.UNREACHABLE,
                f"HTTP {method} {url} failed: {type(error).__name__}: {error}",
            ) from None
        return response.status, response.body


Read = Callable[[MetadataRead], Answer]
Clock = Callable[[], float]


class Sweep:
    apiserver: Apiserver
    read: Read
    limit: int
    interval: float
    clock: Clock
    stop: threading.Event
    slots: threading.Condition
    running: int
    reach: Reach
    failures: int
    coordinator: threading.Thread | None
    readers: set[threading.Thread]

    def __init__(
        self,
        apiserver: Apiserver,
        read: Read,
        limit: int,
        interval: float,
        clock: Clock = time.monotonic,
    ) -> None:
        self.apiserver = apiserver
        self.read = read
        self.limit = limit
        self.interval = interval
        self.clock = clock
        self.stop = threading.Event()
        self.slots = threading.Condition()
        self.running = 0
        self.reach = Reach.AVAILABLE
        self.failures = 0
        self.coordinator = None
        self.readers = set()

    def start(self) -> None:
        if self.coordinator is not None:
            return
        logger.info(
            f"Sweeping the schema reads due at {self.apiserver.url} every "
            f"{self.interval:g}s, {self.limit} at once"
        )
        self.coordinator = threading.Thread(
            target=self.run, name="explorer-sweep", daemon=True
        )
        self.coordinator.start()

    def shutdown(self) -> None:
        self.stop.set()
        with self.slots:
            self.slots.notify_all()

    def join(self) -> None:
        deadline = time.monotonic() + JOIN_SECONDS
        with self.slots:
            readers = list(self.readers)
        for thread in [self.coordinator, *readers]:
            if thread is not None:
                thread.join(max(0.0, deadline - time.monotonic()))

    def run(self) -> None:
        while self.take_slot():
            try:
                due = self.apiserver.next_due()
            except Unavailable as unavailable:
                self.give_slot()
                self.reached(unavailable.reach, str(unavailable))
                self.failures += 1
                self.stop.wait(self.backoff())
                continue
            except Exception as error:  # noqa: BLE001 - the sweep outlives any one read
                self.give_slot()
                self.reached(
                    Reach.FAILING, f"the explorer raised {type(error).__name__}"
                )
                self.failures += 1
                self.stop.wait(self.backoff())
                continue
            self.reached(Reach.AVAILABLE, "")
            self.failures = 0
            if due is None:
                self.give_slot()
                self.stop.wait(self.interval)
                continue
            self.start_reader(due)

    def take_slot(self) -> bool:
        with self.slots:
            self.slots.wait_for(lambda: self.stop.is_set() or self.running < self.limit)
            if self.stop.is_set():
                return False
            self.running += 1
            return True

    def give_slot(self) -> None:
        with self.slots:
            self.running -= 1
            self.slots.notify_all()

    def backoff(self) -> float:
        longest = max(self.interval, MAX_BACKOFF_SECONDS)
        return min(self.interval * 2 ** min(self.failures, 16), longest)

    def reached(self, reach: Reach, detail: str) -> None:
        if reach is self.reach:
            return
        self.reach = reach
        if reach is Reach.AVAILABLE:
            logger.info("The apiserver hands out schema reads again")
        else:
            logger.warning(f"Cannot take schema reads, backing off: {detail}")

    def start_reader(self, due: Due) -> None:
        reader = threading.Thread(
            target=self.serve,
            args=(due,),
            name=f"explorer-sweep-{due.claim.connection_id}",
            daemon=True,
        )
        with self.slots:
            self.readers.add(reader)
        try:
            reader.start()
        except BaseException:
            self.ended(reader)
            raise

    def ended(self, reader: threading.Thread) -> None:
        with self.slots:
            self.readers.discard(reader)
            self.running -= 1
            self.slots.notify_all()

    def serve(self, due: Due) -> None:
        try:
            content = self.answer(due)
            if content is not None and not self.stop.is_set():
                self.store(due.claim, content)
        except Exception as error:  # noqa: BLE001 - the sweep outlives any one read
            logger.error(
                f"The schema read of connection {due.claim.connection_id} failed "
                f"unstored: {type(error).__name__}"
            )
        finally:
            self.ended(threading.current_thread())

    # A read the shutdown cut short is not stored: its claim stays counted as
    # a failure and the next explorer reads it again past the backoff.
    def answer(self, due: Due) -> bytes | None:
        if due.read is None:
            logger.warning(
                f"The schema read of connection {due.claim.connection_id} is "
                f"invalid: {due.problem}"
            )
            return invalid_call(due.problem or "")
        try:
            answer = self.read(due.read)
        except Stopping:
            return None
        logger.info(
            f"The schema read of connection {due.claim.connection_id} {answer.status}"
        )
        return answer.content

    def store(self, claim: Claim, content: bytes) -> None:
        connection = claim.connection_id
        closes = self.clock() + claim.store_window_seconds
        attempt = 0
        detail = "the store window closed"
        while True:
            remaining = closes - self.clock()
            if remaining <= 0:
                logger.error(
                    f"Dropped the schema read of connection {connection} after "
                    f"{attempt} attempts to store it: {detail}"
                )
                return
            attempt += 1
            try:
                status = self.apiserver.store(claim, content, remaining)
            except Unavailable as unavailable:
                status, detail = None, str(unavailable)
            else:
                detail = f"answered {status}"
            if status == HTTPStatus.OK:
                return
            if status in (HTTPStatus.NOT_FOUND, HTTPStatus.CONFLICT):
                logger.info(
                    f"Dropped the schema read of connection {connection}: "
                    f"the apiserver {detail}"
                )
                return
            if status is not None and not retriable(status):
                logger.error(
                    f"Dropped the schema read of connection {connection} "
                    f"({len(content)} bytes): the apiserver {detail}"
                )
                return
            if self.interval >= closes - self.clock() or self.stop.wait(self.interval):
                logger.error(
                    f"Dropped the schema read of connection {connection} after "
                    f"{attempt} attempts to store it: {detail}"
                )
                return


def retriable(status: int) -> bool:
    return status >= HTTPStatus.INTERNAL_SERVER_ERROR or status in (
        HTTPStatus.REQUEST_TIMEOUT,
        HTTPStatus.TOO_MANY_REQUESTS,
    )
