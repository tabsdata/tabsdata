#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

import threading
from collections.abc import Callable
from typing import Any


class EntityTimeout(Exception):
    pass


# Set once a call outlives its timeout: its thread, and whatever the driver
# holds, stays in this process, so the worker that ran it is retired.
left_behind = threading.Event()


def call_with_timeout(call: Callable[[], Any], timeout: float) -> Any:
    outcome: list[tuple[bool, Any]] = []

    def run() -> None:
        try:
            outcome.append((True, call()))
        except BaseException as error:  # noqa: BLE001 - raised again by the caller
            outcome.append((False, error))

    worker = threading.Thread(target=run, daemon=True)
    worker.start()
    worker.join(timeout)
    if not outcome:
        left_behind.set()
        raise EntityTimeout(f"exceeded {timeout:g}s")
    succeeded, value = outcome[0]
    if not succeeded:
        raise value
    return value
