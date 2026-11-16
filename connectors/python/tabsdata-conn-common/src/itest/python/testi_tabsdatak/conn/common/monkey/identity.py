#
# Copyright 2026 Tabsdata Inc.
#

"""The identity monkey: bursts of conflicting identity writes on a few users and
projects, fired at once, against what must hold whatever order they land in. A
session dies with its user's password change, disable or delete, including one
a racing login minted; the old password stops working and the new one works; a
deleted or disabled user cannot log in; a refreshed session is valid and a
logged out one is not. Grants go through the flat ``/permission-grants`` facade,
which only the simple security mode serves."""

from __future__ import annotations

import random
import threading
import uuid
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor

from testi_tabsdatak.conn.common.monkey.storm import (
    Traffic,
    fire,
    new_password,
    succeeded,
)

PROJECT_PERMISSIONS = ("view_project", "develop_project", "manage_project")
SERVICE_TOKEN_SLOTS = (1, 2)
FIXED_USERS = 8
FIXED_PROJECTS = 3
LOGINS_BEFORE_A_CHANGE = 3
LOGINS_BEFORE_A_DISABLE = 2
SIMPLE = "simple"
RBAC = "rbac"


def security_mode(traffic: Traffic) -> str:
    response = traffic.admin_call("security_mode_probe", "GET", "/roles")
    return RBAC if succeeded(response) else SIMPLE


class IdentityStorm:
    def __init__(self, traffic: Traffic, rng: random.Random, width: int, mode: str):
        self.traffic = traffic
        self.rng = rng
        self.width = width
        self.mode = mode
        self.tag = f"{rng.getrandbits(24):06x}"
        self.lock = threading.Lock()
        self.passwords: dict[str, str] = {}
        self.deleted: set[str] = set()
        self.created_users: set[str] = set()
        self.created_projects: set[str] = set()
        self.projects = [f"p{self.tag}{index}" for index in range(FIXED_PROJECTS)]
        self.holder = f"t{self.tag}"
        self.holder_token: str | None = None

    def bursts(self) -> list[Callable[[ThreadPoolExecutor], None]]:
        bursts = [
            self.password_vs_login,
            self.create_vs_login,
            self.delete_user_vs_project,
            self.disable_vs_use,
            self.service_tokens,
            self.logins_refresh_logout,
        ]
        if self.mode == SIMPLE:
            bursts.append(self.grant_churn)
        return bursts

    def name(self, kind: str) -> str:
        return f"{kind}{self.tag}{uuid.UUID(int=self.rng.getrandbits(128)).hex[:8]}"

    def fixed_user(self) -> str:
        return f"u{self.tag}{self.rng.randrange(FIXED_USERS)}"

    def password_of(self, name: str) -> str | None:
        with self.lock:
            return self.passwords.get(name)

    def create_user(self, name: str) -> str | None:
        with self.lock:
            self.created_users.add(name)
        password = self.traffic.create_user(name)
        if password is not None:
            with self.lock:
                self.passwords[name] = password
        return password

    def create_project(self, name: str) -> bool:
        with self.lock:
            self.created_projects.add(name)
        response = self.traffic.admin_call(
            "project_create",
            "POST",
            "/projects",
            json={"name": name, "description": "identity monkey"},
        )
        return self.traffic.accepted(response, f"Creating the project {name}")

    def delete_project(self, name: str, op: str = "project_delete"):
        return self.traffic.admin_call(op, "DELETE", f"/projects/{name}")

    def grant(self, op: str, method: str, user: str, project: str, permission: str):
        return self.traffic.admin_call(
            op,
            method,
            "/permission-grants",
            json={"user": user, "permission": permission, "project": project},
        )

    def set_up(self) -> None:
        for project in self.projects:
            self.create_project(project)
        for index in range(FIXED_USERS):
            self.create_user(f"u{self.tag}{index}")
        password = self.create_user(self.holder)
        if password is not None:
            self.holder_token = self.traffic.login(self.holder, password)[0]

    def dies(self, name: str, token: str, reason: str) -> None:
        if self.traffic.alive(token, "info_after") == 200:
            self.traffic.problem(f"A session of {name} is still valid after {reason}")

    def password_vs_login(self, executor: ThreadPoolExecutor) -> None:
        name = self.fixed_user()
        password = self.password_of(name)
        if password is None:
            self.create_user(name)
            return
        logins = (
            self.traffic.login(name, password) for _ in range(LOGINS_BEFORE_A_CHANGE)
        )
        tokens = [token for token, _ in logins if token]
        changed = new_password()
        outcome = {}
        racing: list[str] = []

        def change() -> None:
            outcome["changed"] = self.traffic.call(
                "password_change",
                "POST",
                "/auth/password_change",
                json={"name": name, "old_password": password, "new_password": changed},
            )

        def login() -> None:
            token = self.traffic.login(name, password, "login_racing_change")[0]
            if token:
                with self.lock:
                    racing.append(token)

        def use(token: str) -> Callable[[], None]:
            return lambda: self.traffic.alive(token, "info_racing_change")

        jobs: list[Callable[[], None]] = [change]
        for _ in range(self.width - 1):
            if tokens and self.rng.random() < 0.5:
                jobs.append(use(self.rng.choice(tokens)))
            else:
                jobs.append(login)
        fire(executor, self.traffic, "password_vs_login", jobs)
        if not self.traffic.accepted(
            outcome.get("changed"), f"The password change of {name}"
        ):
            return
        with self.lock:
            self.passwords[name] = changed
        for token in tokens:
            self.dies(name, token, "a password change")
        for token in racing:
            self.dies(name, token, "a password change (racing login)")
        if self.traffic.login(name, password, "login_old_password")[0]:
            self.traffic.problem(f"{name} logs in with its old password")
        if not self.traffic.login(name, changed, "login_new_password")[0]:
            self.traffic.problem(f"{name} cannot log in with its new password")

    def create_vs_login(self, executor: ThreadPoolExecutor) -> None:
        names = [self.name("c") for _ in range(self.width // 2)]
        with self.lock:
            existing = sorted(self.passwords.items())

        def create(name: str) -> Callable[[], None]:
            return lambda: self.create_user(name)

        def login(name: str, password: str) -> Callable[[], None]:
            return lambda: self.traffic.login(name, password, "login_racing_create")

        jobs = [create(name) for name in names]
        for _ in range(self.width - len(names)):
            if existing:
                jobs.append(login(*self.rng.choice(existing)))
        fire(executor, self.traffic, "create_vs_login", jobs)
        for name in names:
            password = self.password_of(name)
            if password and not self.traffic.login(name, password, "login_created")[0]:
                self.traffic.problem(f"The created user {name} cannot log in")

    def delete_user_vs_project(self, executor: ThreadPoolExecutor) -> None:
        name = self.name("d")
        password = self.create_user(name)
        project = self.name("q")
        if password is None or not self.create_project(project):
            return
        if self.mode == SIMPLE:
            for permission in PROJECT_PERMISSIONS:
                self.grant("grant", "POST", name, project, permission)
            self.grant(
                "grant",
                "POST",
                name,
                self.rng.choice(self.projects),
                self.rng.choice(PROJECT_PERMISSIONS),
            )
        token = self.traffic.login(name, password)[0]
        outcome = {}
        racing: list[str] = []

        def delete_user() -> None:
            outcome["user"] = self.traffic.admin_call(
                "user_delete", "DELETE", f"/users/{name}"
            )

        def delete_project() -> None:
            outcome["project"] = self.delete_project(project)

        def membership(method: str, target: str, permission: str):
            op = "grant_racing_delete" if method == "POST" else "revoke_racing_delete"
            return lambda: self.grant(op, method, name, target, permission)

        def use() -> None:
            if token:
                self.traffic.alive(token, "info_racing_delete")
            minted = self.traffic.login(name, password, "login_racing_delete")[0]
            if minted:
                with self.lock:
                    racing.append(minted)

        jobs: list[Callable[[], None]] = [delete_user, delete_project]
        for _ in range(self.width - 2):
            if self.mode == SIMPLE and self.rng.random() < 0.5:
                target = self.rng.choice([project, project, *self.projects])
                method = "POST" if self.rng.random() < 0.6 else "DELETE"
                jobs.append(
                    membership(method, target, self.rng.choice(PROJECT_PERMISSIONS))
                )
            else:
                jobs.append(use)
        fire(executor, self.traffic, "delete_user_vs_project", jobs)
        if self.traffic.accepted(outcome.get("user"), f"Deleting {name}"):
            with self.lock:
                self.passwords.pop(name, None)
                self.deleted.add(name)
            if token:
                self.dies(name, token, "its deletion")
            for minted in racing:
                self.dies(name, minted, "its deletion (racing login)")
            if self.traffic.login(name, password, "login_deleted")[0]:
                self.traffic.problem(f"The deleted user {name} logs in")
        self.traffic.accepted(outcome.get("project"), f"Deleting the project {project}")

    def grant_churn(self, executor: ThreadPoolExecutor) -> None:
        project = self.name("g")
        if not self.create_project(project):
            return
        with self.lock:
            users = sorted(self.passwords.items())
        if not users:
            return

        def change(method: str, user: str, permission: str) -> Callable[[], None]:
            op = (
                "grant_racing_project_delete"
                if method == "POST"
                else "revoke_racing_project_delete"
            )
            return lambda: self.grant(op, method, user, project, permission)

        def describe() -> None:
            self.traffic.admin_call(
                "project_update",
                "POST",
                f"/projects/{project}",
                json={"description": uuid.uuid4().hex[:8]},
            )

        def read(name: str, password: str) -> Callable[[], None]:
            def run() -> None:
                token = self.traffic.login(name, password, "login_racing_project")[0]
                if token:
                    self.traffic.call(
                        "project_read_racing_delete",
                        "GET",
                        f"/projects/{project}",
                        token=token,
                    )

            return run

        jobs: list[Callable[[], None]] = [
            lambda: self.delete_project(project, "project_delete_racing_grants")
        ]
        for _ in range(self.width - 1):
            roll = self.rng.random()
            user, password = self.rng.choice(users)
            permission = self.rng.choice(PROJECT_PERMISSIONS)
            if roll < 0.4:
                jobs.append(change("POST", user, permission))
            elif roll < 0.6:
                jobs.append(change("DELETE", user, permission))
            elif roll < 0.8:
                jobs.append(describe)
            else:
                jobs.append(read(user, password))
        fire(executor, self.traffic, "grant_churn", jobs)
        self.delete_project(project, "project_delete_after")

    def disable_vs_use(self, executor: ThreadPoolExecutor) -> None:
        name = self.fixed_user()
        password = self.password_of(name)
        if password is None:
            self.create_user(name)
            return
        logins = (
            self.traffic.login(name, password) for _ in range(LOGINS_BEFORE_A_DISABLE)
        )
        tokens = [token for token, _ in logins if token]
        outcome = {}
        racing: list[str] = []

        def disable() -> None:
            outcome["disabled"] = self.traffic.admin_call(
                "user_disable", "POST", f"/users/{name}", json={"enabled": False}
            )

        def use(token: str) -> Callable[[], None]:
            return lambda: self.traffic.alive(token, "info_racing_disable")

        def login() -> None:
            minted = self.traffic.login(name, password, "login_racing_disable")[0]
            if minted:
                with self.lock:
                    racing.append(minted)

        jobs: list[Callable[[], None]] = [disable]
        for _ in range(self.width - 1):
            if tokens and self.rng.random() < 0.5:
                jobs.append(use(self.rng.choice(tokens)))
            else:
                jobs.append(login)
        fire(executor, self.traffic, "disable_vs_use", jobs)
        if self.traffic.accepted(outcome.get("disabled"), f"Disabling {name}"):
            for token in tokens:
                self.dies(name, token, "a disable")
            for minted in racing:
                self.dies(name, minted, "a disable (racing login)")
            if self.traffic.login(name, password, "login_disabled")[0]:
                self.traffic.problem(f"The disabled user {name} logs in")
        response = self.traffic.admin_call(
            "user_enable", "POST", f"/users/{name}", json={"enabled": True}
        )
        self.traffic.accepted(response, f"Enabling {name} again")

    def service_tokens(self, executor: ThreadPoolExecutor) -> None:
        token = self.holder_token
        if token is None:
            return

        def create(slot: int) -> Callable[[], None]:
            return lambda: self.traffic.call(
                "token_create",
                "POST",
                f"/auth/service-tokens/{slot}",
                token=token,
                json={"expires_in_days": 1, "comment": "identity monkey"},
            )

        def revoke(slot: int) -> Callable[[], None]:
            return lambda: self.traffic.call(
                "token_revoke", "DELETE", f"/auth/service-tokens/{slot}", token=token
            )

        jobs = [
            (create if self.rng.random() < 0.6 else revoke)(
                self.rng.choice(SERVICE_TOKEN_SLOTS)
            )
            for _ in range(self.width)
        ]
        fire(executor, self.traffic, "service_tokens", jobs)
        response = self.traffic.call(
            "token_list", "GET", "/auth/service-tokens", token=token
        )
        if succeeded(response):
            listed = (response.json().get("data") or {}).get("data") or []
            if len(listed) > len(SERVICE_TOKEN_SLOTS):
                self.traffic.problem(
                    f"{self.holder} holds {len(listed)} service tokens in "
                    f"{len(SERVICE_TOKEN_SLOTS)} slots"
                )

    def logins_refresh_logout(self, executor: ThreadPoolExecutor) -> None:
        with self.lock:
            users = sorted(self.passwords.items())
        if not users:
            return

        def run(name: str, password: str, roll: float) -> Callable[[], None]:
            def go() -> None:
                token, refresh = self.traffic.login(name, password, "login_storm")
                if not token:
                    return
                if roll < 0.4:
                    response = self.traffic.call(
                        "refresh",
                        "POST",
                        "/auth/refresh",
                        token=token,
                        data={"refresh_token": refresh, "grant_type": "refresh_token"},
                    )
                    if (
                        succeeded(response)
                        and self.traffic.alive(response.json()["access_token"]) != 200
                    ):
                        self.traffic.problem(f"A refreshed session of {name} is dead")
                elif roll < 0.8:
                    self.traffic.call(
                        "logout", "POST", "/auth/logout", token=token, json={}
                    )
                    if self.traffic.alive(token, "info_after_logout") == 200:
                        self.traffic.problem(
                            f"A session of {name} is valid after its logout"
                        )

            return go

        jobs = [
            run(*self.rng.choice(users), self.rng.random()) for _ in range(self.width)
        ]
        fire(executor, self.traffic, "logins_refresh_logout", jobs)

    def settle(self) -> list[str]:
        problems = []
        for name in sorted(self.deleted):
            response = self.traffic.admin_call(
                "settle_read_deleted", "GET", f"/users/{name}"
            )
            if response is not None and response.status_code != 404:
                problems.append(f"The deleted user {name} reads {response.status_code}")
        for name, password in sorted(self.passwords.items()):
            response = self.traffic.admin_call(
                "settle_read_live", "GET", f"/users/{name}"
            )
            if response is None or response.status_code != 200:
                status = None if response is None else response.status_code
                problems.append(f"The live user {name} reads {status}")
            elif not self.traffic.login(name, password, "settle_login")[0]:
                problems.append(
                    f"The live user {name} cannot log in with its last password"
                )
        return problems

    def clean_up(self) -> None:
        for name in sorted(self.created_users - self.deleted):
            self.traffic.admin_call("clean_up_user", "DELETE", f"/users/{name}")
        for project in sorted(self.created_projects):
            self.traffic.admin_call(
                "clean_up_project", "DELETE", f"/projects/{project}"
            )
