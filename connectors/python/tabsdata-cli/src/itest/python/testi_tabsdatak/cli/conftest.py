#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

import pytest

from tabsdatak.cli._unattended import UNATTENDED_MARKERS


@pytest.fixture(autouse=True)
def _neutralize_tdk_env(monkeypatch):
    # TDK_* credentials turn stateless mode on, and an agent's markers turn
    # agent mode on; clear them so the suite runs the same wherever it runs.
    for var in (
        "TDK_BEARER",
        "TDK_TOKEN",
        "TDK_SERVER",
        "TDK_PROJECT",
        "TDK_AGENT",
        *UNATTENDED_MARKERS,
    ):
        monkeypatch.delenv(var, raising=False)
