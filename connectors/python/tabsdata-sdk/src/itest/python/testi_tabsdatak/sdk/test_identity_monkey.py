#
# Copyright 2026 Tabsdata Inc.
#

"""A monkey run over identities: bursts of user creates, password changes,
logins, refreshes, logouts, disables, deletes, service tokens and project
grants, each fired at once from a barrier so they contend for the same rows,
then settled (see ``monkey.identity``): live users log in with their last
password, deleted ones read 404, no session outlives the change that should
end it, and nothing answers a 5xx other than 503.

Settings: ``TD_MONKEY_OPERATIONS`` (bursts, 64), ``TD_MONKEY_LANES`` (requests
per burst, 16), ``TD_MONKEY_SEED``, ``TD_MONKEY_RUN_TIMEOUT_SECONDS`` (900) and
``TD_MONKEY_PROGRESS`` (as the workload monkey)."""

from __future__ import annotations

import os
import random
import time

import pytest
from tabsdatax.itest.fixture.instances.tabsdata import Instance, tabsdata_instance

from testi_tabsdatak.conn.common.monkey.identity import IdentityStorm, security_mode
from testi_tabsdatak.conn.common.monkey.progress import (
    SETTLE,
    SETUP,
    Progress,
    counted,
)
from testi_tabsdatak.conn.common.monkey.storm import Traffic, conclude, run_bursts

OPERATIONS = int(os.environ.get("TD_MONKEY_OPERATIONS", "64"))
LANES = int(os.environ.get("TD_MONKEY_LANES", "16"))
SEED = os.environ.get("TD_MONKEY_SEED")
RUN_TIMEOUT_SECONDS = int(os.environ.get("TD_MONKEY_RUN_TIMEOUT_SECONDS", "900"))
PROGRESS = os.environ.get("TD_MONKEY_PROGRESS")

pytestmark = [
    pytest.mark.sdk,
    pytest.mark.slow,
    pytest.mark.monkey,
    pytest.mark.xdist_group("monkey_seq"),
]


@pytest.fixture
def progress():
    reporter = Progress.open(PROGRESS)
    yield reporter
    reporter.close()


@tabsdata_instance(consumer="tdtest")
@pytest.mark.timeout(RUN_TIMEOUT_SECONDS, func_only=True)
def test_identities_hold_under_a_monkey_run(
    instance_tdtest: Instance, progress: Progress
):
    seed = int(SEED) if SEED else random.SystemRandom().randrange(2**32)
    rng = random.Random(seed)
    api = instance_tdtest.apiserver
    traffic = Traffic(api.host, api.port, api.superuser.user, api.superuser.password)
    mode = security_mode(traffic)
    storm = IdentityStorm(traffic, rng, LANES, mode)
    progress.layout(["-"])
    progress(
        f"Identity run seed {seed}: {counted(OPERATIONS, 'burst')} of "
        f"{counted(LANES, 'request')} in {mode} security mode, tag {storm.tag}",
        SETUP,
    )
    started = time.monotonic()
    try:
        storm.set_up()
        run_bursts(traffic, rng, storm.bursts(), OPERATIONS, LANES, progress)
        progress("Settling", SETTLE)
        problems = storm.settle()
    finally:
        storm.clean_up()
    problems = list(traffic.problems) + problems
    progress(f"Requests by status: {traffic.summary()}", SETTLE)
    conclude(progress, problems, started, f"Identity run (seed {seed}, {mode}) failed:")
