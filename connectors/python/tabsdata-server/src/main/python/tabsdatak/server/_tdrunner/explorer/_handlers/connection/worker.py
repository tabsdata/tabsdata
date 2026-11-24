#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

import json
import logging
import multiprocessing
import signal
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from multiprocessing.connection import Connection, wait
from multiprocessing.process import BaseProcess
from pathlib import Path
from typing import Any

from tabsdatak._logging import setup_logging
from tabsdatak.server._tdrunner.explorer._handlers.connection import calls, timeout
from tabsdatak.server._tdrunner.explorer._handlers.connection.explorer import (
    STATUS_FAILED,
    STATUS_TIMEOUT,
    Outcome,
    reported_failure,
)
from tabsdatak.server._tdrunner.explorer._handlers.connection.isolation import (
    hide_from_other_processes,
)
from tabsdatak.server._tdrunner.explorer._handlers.connection.secrets import LogScrubber

logger = logging.getLogger(__name__)

# Never fork: the service runs threads and an event loop, and spawn starts a
# worker the same way on every system.
CONTEXT = multiprocessing.get_context("spawn")
READY = "ready"
STOP_SECONDS = 2.0
KILL_SECONDS = 1.0
WORKER_DIED = "worker_died"

Prepare = Callable[[], None]


@dataclass(frozen=True)
class Answer:
    status: str
    content: bytes
    reported: str | None = None

    @classmethod
    def of(cls, outcome: Outcome) -> Answer:
        return cls(outcome["status"], encode(outcome), reported_failure(outcome))


def encode(outcome: Outcome) -> bytes:
    return json.dumps(
        outcome, ensure_ascii=False, allow_nan=False, separators=(",", ":")
    ).encode("utf-8")


def timed_out(seconds: float) -> Answer:
    return Answer.of({
        "status": STATUS_TIMEOUT,
        "error": {"code": STATUS_TIMEOUT, "message": f"exceeded {seconds:g}s"},
    })


def worker_died(kind: str, exitcode: int | None) -> Answer:
    return Answer.of({
        "status": STATUS_FAILED,
        "error": {
            "code": WORKER_DIED,
            "message": f"The worker running the {kind} call exited with code "
            f"{exitcode}",
        },
    })


class WorkerLate(Exception):
    pass


class WorkerDied(Exception):
    exitcode: int | None

    def __init__(self, exitcode: int | None) -> None:
        super().__init__(f"exited with code {exitcode}")
        self.exitcode = exitcode


class Stopping(Exception):
    pass


def serve(
    connection: Connection,
    logging_configuration: Path | None,
    prepare: Prepare | None,
) -> None:
    hide_from_other_processes()
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    setup_logging(logging_configuration)
    logs = LogScrubber()
    logs.install()
    if prepare is not None:
        prepare()
    connection.send(READY)
    while True:
        try:
            request = connection.recv()
        except (EOFError, OSError):
            return
        outcome = calls.explore(request, logs)
        connection.send((
            outcome["status"],
            reported_failure(outcome),
            timeout.left_behind.is_set(),
        ))
        connection.send_bytes(encode(outcome))


class Worker:
    process: BaseProcess
    connection: Connection
    lock: threading.Lock
    ready: bool
    calls: int

    def __init__(self, process: BaseProcess, connection: Connection) -> None:
        self.process = process
        self.connection = connection
        self.lock = threading.Lock()
        self.ready = False
        self.calls = 0

    @classmethod
    def start(
        cls, name: str, logging_configuration: Path | None, prepare: Prepare | None
    ) -> Worker:
        ours, theirs = CONTEXT.Pipe()
        process = CONTEXT.Process(
            target=serve, args=(theirs, logging_configuration, prepare), name=name
        )
        process.start()
        theirs.close()
        return cls(process, ours)

    def run(self, request: calls.ExplorerCall, deadline: float) -> tuple[Answer, bool]:
        self.wait_ready(deadline)
        self.calls += 1
        try:
            self.connection.send(request)
        except OSError as error:
            raise self.died() from error
        status, reported, retire = self.receive(deadline, self.connection.recv)
        content = self.receive(deadline, self.connection.recv_bytes)
        return Answer(status, content, reported), retire

    def wait_ready(self, deadline: float) -> None:
        if not self.ready:
            self.receive(deadline, self.connection.recv)
            self.ready = True

    # The pipe is read only when it holds data: a dead worker whose pipe stays
    # open (a driver's own child holding it) would otherwise block the read.
    def receive(self, deadline: float, read: Callable[[], Any]) -> Any:
        left = max(0.0, deadline - time.monotonic())
        ready = wait([self.connection, self.process.sentinel], left)
        if self.connection in ready:
            try:
                return read()
            except (EOFError, OSError) as error:
                raise self.died() from error
        if ready:
            raise self.died()
        raise WorkerLate()

    def died(self) -> WorkerDied:
        with self.lock:
            self.process.join(KILL_SECONDS)
            return WorkerDied(self.process.exitcode)

    def release(self) -> None:
        self.connection.close()

    def stop(self) -> None:
        self.release()
        if self.calls:
            with self.lock:
                self.process.join(STOP_SECONDS)
        self.end()

    def end(self) -> None:
        with self.lock:
            if self.process.is_alive():
                self.process.kill()
                self.process.join(KILL_SECONDS)


class WorkerPool:
    name: str
    limit: int
    retire_after: int
    start: Callable[[str], Worker]
    lock: threading.Lock
    idle: list[Worker]
    busy: set[Worker]
    stopping: bool
    started: int

    def __init__(
        self,
        name: str,
        limit: int,
        retire_after: int,
        start: Callable[[str], Worker],
    ) -> None:
        self.name = name
        self.limit = limit
        self.retire_after = retire_after
        self.start = start
        self.lock = threading.Lock()
        self.idle = []
        self.busy = set()
        self.stopping = False
        self.started = 0

    def warm(self) -> None:
        with self.lock:
            if self.stopping or self.idle or len(self.busy) >= self.limit:
                return
            self.idle.append(self.new_worker())

    def new_worker(self) -> Worker:
        self.started += 1
        return self.start(f"explorer-{self.name}-{self.started}")

    def call(self, request: calls.ExplorerCall) -> Answer:
        kind = request.kind.value
        seconds = request.timeout_seconds
        deadline = time.monotonic() + seconds + request.grace_seconds
        worker = self.take()
        keep = False
        try:
            answer, retire = worker.run(request, deadline)
            keep = not retire and worker.calls < self.retire_after
            return answer
        except WorkerLate:
            if self.stopping:
                raise Stopping() from None
            logger.warning(
                f"A {kind} call passed its {seconds:g}s timeout: killing its worker"
            )
            worker.end()
            return timed_out(seconds)
        except WorkerDied as died:
            if self.stopping:
                raise Stopping() from None
            logger.error(f"The worker running a {kind} call {died}")
            return worker_died(kind, died.exitcode)
        finally:
            self.settle(worker, keep)

    def settle(self, worker: Worker, keep: bool) -> None:
        try:
            self.give_back(worker, keep)
            self.warm()
        except Exception as error:  # noqa: BLE001 - the call is answered regardless
            logger.error(f"Cannot settle the {self.name} workers: {error}")

    def take(self) -> Worker:
        with self.lock:
            if self.stopping:
                raise Stopping()
            worker = self.live_idle() or self.new_worker()
            self.busy.add(worker)
            return worker

    def live_idle(self) -> Worker | None:
        while self.idle:
            worker = self.idle.pop()
            if worker.process.is_alive():
                return worker
            worker.release()
        return None

    def give_back(self, worker: Worker, keep: bool) -> None:
        with self.lock:
            self.busy.discard(worker)
            if keep and not self.stopping:
                self.idle.append(worker)
                return
        worker.stop()

    def shutdown(self) -> None:
        with self.lock:
            self.stopping = True
            idle, busy = self.idle, list(self.busy)
            self.idle = []
        for worker in busy:
            worker.end()
        for worker in idle:
            worker.release()
        for worker in idle:
            worker.stop()
