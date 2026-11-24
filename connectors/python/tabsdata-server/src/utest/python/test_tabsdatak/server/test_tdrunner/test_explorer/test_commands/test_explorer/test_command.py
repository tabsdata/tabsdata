#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

import os

import pytest

from tabsdatak.server._tdrunner.function._commons.error.command import (
    InvalidOptionsError,
    UndefinedEnvError,
)
from tabsdatak.server._tdrunner.explorer._handlers.connection.service import (
    ExplorerSettings,
)
from tabsdatak.server._tdrunner.explorer.commands.explorer import (
    build_command_parser,
    main,
)
from tabsdatak.server._tdrunner.explorer.commands.explorer import runner
from tabsdatak.server._tdrunner.explorer.commands.explorer.runner import (
    ConnectionExplorerRunner,
)

pytestmark = [pytest.mark.unit, pytest.mark.tabsdatak]

TOKEN_VARIABLE = "TD_EXPLORER_SERVICE_TOKEN"


def parse(*values: str):
    return build_command_parser().parse([
        "--listen-port",
        "2470",
        "--service-token",
        f"env:{TOKEN_VARIABLE}",
        *values,
    ])


def test_main_carries_tabsdata_command_metadata():
    assert getattr(main, "tabsdata_command", False) is True
    assert getattr(main, "tabsdata_command_name", None) == "td-connection-explorer"


def test_the_options_default_to_a_local_listener_and_the_default_limits():
    arguments = parse()
    assert arguments.listen_address == "127.0.0.1"
    assert arguments.listen_port == 2470
    assert arguments.max_concurrent_samples == 4
    assert arguments.max_concurrent_metadata == 2
    assert arguments.logging_configuration is None
    assert arguments.apiserver_url is None
    assert arguments.sweep_interval == 5.0


def test_the_service_token_is_read_from_the_environment_and_left_out_of_it(
    monkeypatch, tmp_path
):
    monkeypatch.setenv(TOKEN_VARIABLE, "the-token")
    arguments = parse(
        "--max-concurrent-samples",
        "2",
        "--max-concurrent-metadata",
        "1",
        "--logging-configuration",
        str(tmp_path / "logging.yaml"),
        "--apiserver-url",
        "http://127.0.0.1:2458",
        "--sweep-interval",
        "0.5",
    )
    assert ConnectionExplorerRunner(arguments).settings() == ExplorerSettings(
        token="the-token",
        max_concurrent_samples=2,
        max_concurrent_metadata=1,
        logging_configuration=tmp_path / "logging.yaml",
        apiserver_url="http://127.0.0.1:2458",
        sweep_interval=0.5,
    )
    assert TOKEN_VARIABLE not in os.environ


def test_an_unset_service_token_variable_is_refused(monkeypatch):
    monkeypatch.delenv(TOKEN_VARIABLE, raising=False)
    with pytest.raises(UndefinedEnvError):
        ConnectionExplorerRunner(parse()).settings()


def test_an_empty_service_token_is_refused():
    with pytest.raises(InvalidOptionsError):
        ConnectionExplorerRunner(parse("--service-token", "val:")).settings()


@pytest.mark.parametrize(
    "values",
    [
        ("--max-concurrent-samples", "0"),
        ("--max-concurrent-metadata", "0"),
        ("--sweep-interval", "0"),
        ("--apiserver-url", "127.0.0.1:2458"),
        ("--apiserver-url", "ftp://host"),
    ],
    ids=[
        "no sample concurrency",
        "no metadata concurrency",
        "no sweep interval",
        "apiserver without a scheme",
        "apiserver not over http",
    ],
)
def test_unusable_limits_are_refused(monkeypatch, values):
    monkeypatch.setenv(TOKEN_VARIABLE, "the-token")
    with pytest.raises(InvalidOptionsError):
        ConnectionExplorerRunner(parse(*values)).settings()


def test_the_service_does_not_start_unless_it_hides_from_other_processes(
    monkeypatch,
):
    def cannot_hide() -> None:
        raise OSError(1, "prctl(PR_SET_DUMPABLE): Operation not permitted")

    def settings(self):
        raise AssertionError("the service went on without hiding")

    monkeypatch.setattr(runner, "hide_from_other_processes", cannot_hide)
    monkeypatch.setattr(ConnectionExplorerRunner, "settings", settings)
    with pytest.raises(OSError, match="PR_SET_DUMPABLE"):
        ConnectionExplorerRunner(parse()).run()
