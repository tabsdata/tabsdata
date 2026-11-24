#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

import json
import logging
import sys
import urllib.parse

import pytest

from tabsdatak.server._tdrunner.explorer._handlers.connection.secrets import (
    MAX_ERROR_BYTES,
    LogScrubber,
    Scrubber,
)

pytestmark = [pytest.mark.unit, pytest.mark.tabsdatak]


def test_scrub_replaces_every_secret_value_and_caps_the_text():
    scrubber = Scrubber.of(["bobby", "bobbytoken"])
    assert scrubber.scrub("bobby used bobbytoken") == "*** used ***"
    assert scrubber.scrub("x" * (MAX_ERROR_BYTES * 2)) == "x" * MAX_ERROR_BYTES


def test_scrub_catches_url_encoded_and_json_escaped_secrets():
    secret = 'p@ss w/"q"&=\\'
    scrubber = Scrubber.of([secret])
    for form in [
        urllib.parse.quote(secret, safe=""),
        urllib.parse.quote_plus(secret),
        json.dumps(secret)[1:-1],
    ]:
        assert form != secret
        scrubbed = scrubber.scrub(f"failed with {form} at host")
        assert scrubbed == "failed with *** at host", form


def test_scrub_leaves_values_too_short_to_be_secrets():
    scrubber = Scrubber.of(["543", "a"])
    assert scrubber.scrub("a table on port 543") == "a table on port 543"


def test_scrub_never_splits_a_multibyte_character():
    capped = Scrubber.of([]).scrub("é" * MAX_ERROR_BYTES)
    assert len(capped.encode("utf-8")) <= MAX_ERROR_BYTES
    assert set(capped) == {"é"}


def test_a_scrubber_of_explicit_values_ignores_the_environment(monkeypatch):
    monkeypatch.setenv("SECRET_CONN__PASSWORD", "from-the-environment")
    scrubber = Scrubber.of(["held-in-memory", "abc"])
    text = "held-in-memory, from-the-environment and abc"
    assert scrubber.scrub(text) == "***, from-the-environment and abc"
    assert scrubber.describe(ValueError("bad held-in-memory")) == "ValueError: bad ***"


def _record(msg: str, *args: object) -> logging.LogRecord:
    try:
        raise ValueError("login failed for zuser")
    except ValueError:
        exc_info = sys.exc_info()
    return logging.LogRecord("driver", logging.INFO, __file__, 1, msg, args, exc_info)


def test_a_worker_masks_the_calls_secrets_in_every_record_it_logs():
    logs = LogScrubber()
    record = _record("URI: postgresql://%s:***@host/db", "zuser")

    with logs.masking(Scrubber.of(["zuser"])):
        assert logs.filter(record)

    text = logging.Formatter().format(record)
    assert "zuser" not in text
    assert "URI: postgresql://***:***@host/db" in text
    assert "ValueError: login failed for ***" in text


def test_records_outside_a_call_are_left_as_they_are():
    logs = LogScrubber()
    with logs.masking(Scrubber.of(["zuser"])):
        pass
    record = _record("user %s", "zuser")

    assert logs.filter(record)
    assert record.getMessage() == "user zuser"


def test_records_stay_masked_when_a_left_behind_thread_outlives_the_call():
    logs = LogScrubber()
    with logs.masking(Scrubber.of(["zuser"]), keep_if=lambda: True):
        pass
    record = _record("user %s", "zuser")

    assert logs.filter(record)
    assert record.getMessage() == "user ***"
