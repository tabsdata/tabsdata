#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from tabsdatak.server._tdrunner.explorer._handlers.connection.service import (
    DEFAULT_SWEEP_INTERVAL_SECONDS,
)
from tabsdatak.server._tdrunner.function._commons.run.arguments import (
    Arguments,
    option,
)

DEFAULT_LISTEN_ADDRESS = "127.0.0.1"
DEFAULT_MAX_CONCURRENT_SAMPLES = 4
DEFAULT_MAX_CONCURRENT_METADATA = 2


@dataclass(frozen=True, kw_only=True)
class ConnectionExplorerArguments(Arguments):
    logging_configuration: Path | None = option(
        short="-c",
        default=None,
        help="Path to a logging configuration YAML; the bundled one when omitted.",
    )
    listen_address: str = option(
        default=DEFAULT_LISTEN_ADDRESS,
        help="Address the service listens on.",
    )
    listen_port: int = option(help="Port the service listens on.")
    service_token: str = option(
        help=(
            "Bearer token every call must present; env:<NAME> reads it from "
            "that environment variable."
        ),
    )
    max_concurrent_samples: int = option(
        default=DEFAULT_MAX_CONCURRENT_SAMPLES,
        help="Samples and checks run at once; one more is answered 429.",
    )
    max_concurrent_metadata: int = option(
        default=DEFAULT_MAX_CONCURRENT_METADATA,
        help="Schema reads the sweep runs at once.",
    )
    apiserver_url: str | None = option(
        default=None,
        help=(
            "The apiserver's private base URL (http://host:port) the sweep takes "
            "due schema reads from; without it the service runs no sweep."
        ),
    )
    sweep_interval: float = option(
        default=DEFAULT_SWEEP_INTERVAL_SECONDS,
        help="Seconds the sweep waits before asking again when nothing is due.",
    )
