#
# Copyright 2026 Tabsdata Inc.
#

"""Plumbing shared by the storm monkeys: every request is recorded by status,
any 5xx but 503 is a problem, and a burst releases all its jobs at once from a
barrier, so they contend for the same rows."""

from __future__ import annotations

import random
import threading
import time
import uuid
from collections import Counter, defaultdict
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor

import pytest
import requests

from testi_tabsdatak.conn.common.monkey.model import ERROR, OK
from testi_tabsdatak.conn.common.monkey.progress import (
    FAILED,
    PASSED,
    Progress,
    counted,
    spoken,
)

API = "/api/v1"
REQUEST_TIMEOUT_SECONDS = 120
BARRIER_TIMEOUT_SECONDS = 60
DETAIL_LENGTH = 300
UNAVAILABLE = 503
EXCEPTION = "exc"
REPORTED_PROBLEMS = 30


def new_password() -> str:
    return "pw" + uuid.uuid4().hex[:12]


def succeeded(response: requests.Response | None) -> bool:
    return response is not None and response.ok


def refused(response: requests.Response | None) -> bool:
    return (
        response is not None and not response.ok and response.status_code != UNAVAILABLE
    )


class Traffic:
    def __init__(self, host: str, port: int, admin: str, password: str):
        self.base = f"http://{host}:{port}{API}"
        self.admin_name = admin
        self.admin_password = password
        self.lock = threading.Lock()
        self.counts: dict[str, Counter] = defaultdict(Counter)
        self.problems: list[str] = []
        self.admin = self.login(admin, password, "admin_login")[0]
        if self.admin is None:
            raise AssertionError(f"{admin} cannot log in at {self.base}")

    def problem(self, text: str) -> None:
        with self.lock:
            self.problems.append(text)

    def call(
        self, op: str, method: str, path: str, token: str | None = None, **kwargs
    ) -> requests.Response | None:
        headers = {"Authorization": f"Bearer {token}"} if token else {}
        try:
            response = requests.request(
                method,
                self.base + path,
                headers=headers,
                timeout=REQUEST_TIMEOUT_SECONDS,
                **kwargs,
            )
        except requests.RequestException as error:
            with self.lock:
                self.counts[op][EXCEPTION] += 1
            self.problem(f"{op} {method} {path} raised {type(error).__name__}")
            return None
        status = response.status_code
        with self.lock:
            self.counts[op][status] += 1
        if status >= 500 and status != UNAVAILABLE:
            self.problem(
                f"{op} {method} {path} answered {status}: "
                f"{response.text[:DETAIL_LENGTH]}"
            )
        return response

    def accepted(self, response: requests.Response | None, what: str) -> bool:
        if refused(response):
            self.problem(f"{what} answered {response.status_code}")
        return succeeded(response)

    def admin_call(self, op: str, method: str, path: str, **kwargs):
        return self.call(op, method, path, token=self.admin, **kwargs)

    def login(
        self, name: str, password: str, op: str = "login"
    ) -> tuple[str | None, str | None]:
        response = self.call(
            op, "POST", "/auth/login", json={"name": name, "password": password}
        )
        if response is None or not response.ok:
            return None, None
        body = response.json()
        return body["access_token"], body["refresh_token"]

    def alive(self, token: str, op: str = "info") -> int | None:
        response = self.call(op, "GET", "/auth/info", token=token)
        return None if response is None else response.status_code

    def keep_admin(self) -> None:
        if self.alive(self.admin, "admin_info") != 200:
            self.admin = self.login(
                self.admin_name, self.admin_password, "admin_login"
            )[0]

    def create_user(self, name: str) -> str | None:
        """Creates a user and makes the password change every new user owes
        before its first login; returns the password it ends with. A refusal
        other than 503 is a problem: nothing a monkey runs opposes a create."""
        password = new_password()
        response = self.admin_call(
            "user_create",
            "POST",
            "/users",
            json={
                "name": name,
                "full_name": name,
                "email": f"{name}@example.com",
                "password": password,
                "enabled": True,
            },
        )
        if not self.accepted(response, f"Creating {name}"):
            return None
        final = new_password()
        response = self.call(
            "first_password_change",
            "POST",
            "/auth/password_change",
            json={"name": name, "old_password": password, "new_password": final},
        )
        if not self.accepted(response, f"The first password change of {name}"):
            return None
        return final

    def user_id(self, name: str) -> str | None:
        response = self.admin_call("user_read", "GET", f"/users/{name}")
        if not succeeded(response):
            return None
        return (response.json().get("data") or {}).get("id")

    def snapshot(self) -> dict[str, Counter]:
        with self.lock:
            return {op: Counter(counts) for op, counts in self.counts.items()}

    def summary(self) -> str:
        totals: Counter = Counter()
        for counts in self.snapshot().values():
            totals.update(counts)
        return ", ".join(
            f"{status}: {count}" for status, count in sorted(totals.items(), key=str)
        )


def fire(
    executor: ThreadPoolExecutor,
    traffic: Traffic,
    name: str,
    jobs: list[Callable[[], None]],
) -> None:
    """Runs the jobs together: each waits on one barrier, so all start at once."""
    barrier = threading.Barrier(len(jobs))

    def run(job: Callable[[], None]) -> None:
        try:
            barrier.wait(BARRIER_TIMEOUT_SECONDS)
            job()
        except threading.BrokenBarrierError:
            traffic.problem(f"{name}: a job never reached the barrier")
        except Exception as error:
            barrier.abort()
            traffic.problem(f"{name} raised {type(error).__name__}: {error}")

    for future in [executor.submit(run, job) for job in jobs]:
        future.result()


def _outcome_of(traffic: Traffic, before: int) -> str:
    return OK if len(traffic.problems) == before else ERROR


def _delta(before: dict[str, Counter], after: dict[str, Counter]) -> str:
    changed: Counter = Counter()
    for op, counts in after.items():
        for status, count in counts.items():
            grown = count - before.get(op, Counter())[status]
            if grown:
                changed[status] += grown
    return " ".join(
        f"{status}x{count}" for status, count in sorted(changed.items(), key=str)
    )


def run_bursts(
    traffic: Traffic,
    rng: random.Random,
    bursts: list[Callable[[ThreadPoolExecutor], None]],
    operations: int,
    lanes: int,
    progress: Progress,
) -> None:
    with ThreadPoolExecutor(max_workers=lanes) as executor:
        for index in range(operations):
            burst = rng.choice(bursts)
            before = traffic.snapshot()
            problems_before = len(traffic.problems)
            begun = time.monotonic()
            burst(executor)
            progress.operation(
                index + 1,
                operations,
                0,
                index,
                burst.__name__,
                None,
                _outcome_of(traffic, problems_before),
                None,
                time.monotonic() - begun,
                _delta(before, traffic.snapshot()),
            )
            traffic.keep_admin()


def conclude(
    progress: Progress, problems: list[str], started: float, failure: str
) -> None:
    elapsed = spoken(time.monotonic() - started)
    if not problems:
        progress(f"Settled after {elapsed}", PASSED)
        return
    progress(f"{counted(len(problems), 'problem')} after {elapsed}", FAILED)
    shown = problems[:REPORTED_PROBLEMS]
    if len(problems) > REPORTED_PROBLEMS:
        shown.append(f"And {len(problems) - REPORTED_PROBLEMS} more problems")
    pytest.fail("\n".join([failure, *shown]), pytrace=False)
