#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

import json
import logging
import urllib.parse
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass

SCRUBBED = "***"
MAX_ERROR_BYTES = 2048
# Shorter values would scrub ordinary words out of every message.
MIN_SECRET_CHARS = 4
ENCODING = "utf-8"


def forms(secret: str) -> set[str]:
    return {
        secret,
        urllib.parse.quote(secret, safe=""),
        urllib.parse.quote_plus(secret),
        json.dumps(secret)[1:-1],
        json.dumps(secret, ensure_ascii=False)[1:-1],
    }


def forms_of(values: Iterable[str]) -> list[str]:
    found = {
        form
        for value in values
        if len(value) >= MIN_SECRET_CHARS
        for form in forms(value)
    }
    return sorted(found, key=len, reverse=True)


def replace_secrets(text: str, secrets: list[str]) -> str:
    for secret in secrets:
        text = text.replace(secret, SCRUBBED)
    return text


@dataclass(frozen=True)
class Scrubber:
    secrets: list[str]

    @classmethod
    def of(cls, values: Iterable[str]) -> Scrubber:
        return cls(forms_of(values))

    def scrub(self, text: str) -> str:
        text = replace_secrets(text, self.secrets)
        encoded = text.encode(ENCODING)
        if len(encoded) <= MAX_ERROR_BYTES:
            return text
        return encoded[:MAX_ERROR_BYTES].decode(ENCODING, errors="ignore")

    def describe(self, error: BaseException) -> str:
        return self.scrub(f"{type(error).__name__}: {error}")


class LogScrubber(logging.Filter):
    """Masks the running call's secrets in each record a worker logs: a
    connector or its driver may log what the call was given."""

    secrets: list[str]

    def __init__(self) -> None:
        super().__init__()
        self.secrets = []

    @contextmanager
    def masking(
        self,
        scrubber: Scrubber,
        keep_if: Callable[[], bool] | None = None,
    ) -> Iterator[None]:
        self.secrets = scrubber.secrets
        try:
            yield
        finally:
            if keep_if is None or not keep_if():
                self.secrets = []

    def filter(self, record: logging.LogRecord) -> bool:
        secrets = self.secrets
        if not secrets:
            return True
        record.msg = replace_secrets(record.getMessage(), secrets)
        record.args = None
        if record.exc_info and not record.exc_text:
            record.exc_text = logging.Formatter().formatException(record.exc_info)
        if record.exc_text:
            record.exc_text = replace_secrets(record.exc_text, secrets)
        if record.stack_info:
            record.stack_info = replace_secrets(record.stack_info, secrets)
        return True

    def install(self) -> None:
        loggers = [logging.getLogger(), *logging.Logger.manager.loggerDict.values()]
        for each in loggers:
            for handler in getattr(each, "handlers", ()):
                handler.addFilter(self)
