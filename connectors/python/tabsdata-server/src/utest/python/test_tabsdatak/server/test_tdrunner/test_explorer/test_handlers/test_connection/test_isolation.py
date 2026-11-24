#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

import os
import sys
import time
from pathlib import Path

import pytest

from tabsdatak.server._tdrunner.explorer._handlers.connection.isolation import (
    hide_from_other_processes,
)
from tabsdatak.server._tdrunner.explorer._handlers.connection.worker import (
    CONTEXT,
    Worker,
)

pytestmark = [
    pytest.mark.unit,
    pytest.mark.tabsdatak,
    pytest.mark.skipif(
        sys.platform != "linux",
        reason="only Linux shows another process's environment under /proc",
    ),
    pytest.mark.skipif(
        sys.platform == "linux" and os.geteuid() == 0,
        reason="root reads every process's /proc entries, dumpable or not",
    ),
]

WAIT_SECONDS = 60


def environ_of(pid: int) -> bytes:
    return Path(f"/proc/{pid}/environ").read_bytes()


def hide_when_told(started, hide, hidden) -> None:
    started.set()
    hide.wait(WAIT_SECONDS)
    hide_from_other_processes()
    hidden.set()
    time.sleep(WAIT_SECONDS)


def test_a_hidden_process_keeps_its_environment_from_others_of_its_user():
    started, hide, hidden = CONTEXT.Event(), CONTEXT.Event(), CONTEXT.Event()
    process = CONTEXT.Process(target=hide_when_told, args=(started, hide, hidden))
    process.start()
    try:
        assert started.wait(WAIT_SECONDS)
        assert environ_of(process.pid)
        hide.set()
        assert hidden.wait(WAIT_SECONDS)
        with pytest.raises(PermissionError):
            environ_of(process.pid)
    finally:
        process.kill()
        process.join()


def test_a_worker_keeps_its_environment_from_others_of_its_user():
    worker = Worker.start("isolated", None, None)
    try:
        worker.wait_ready(time.monotonic() + WAIT_SECONDS)
        with pytest.raises(PermissionError):
            environ_of(worker.process.pid)
    finally:
        worker.stop()
