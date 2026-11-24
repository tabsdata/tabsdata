#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

import asyncio
import logging
import os
import socket
import urllib.parse
from collections.abc import Callable

import uvicorn

from tabsdatak.server._tdrunner.explorer._handlers.connection.isolation import (
    hide_from_other_processes,
)
from tabsdatak.server._tdrunner.explorer._handlers.connection.service import (
    ExplorerService,
    ExplorerSettings,
    create_app,
)
from tabsdatak.server._tdrunner.explorer.commands.explorer.options import (
    ConnectionExplorerArguments,
)
from tabsdatak.server._tdrunner.function._commons.error.command import (
    CommandErrorCode,
)
from tabsdatak.server._tdrunner.function._commons.solver.arguments import (
    ENVIRONMENT_PREFIX,
    resolve_value,
)

logger = logging.getLogger(__name__)

GRACEFUL_SHUTDOWN_SECONDS = 5


class ConnectionExplorerRunner:
    arguments: ConnectionExplorerArguments

    def __init__(self, arguments: ConnectionExplorerArguments) -> None:
        self.arguments = arguments

    def run(self) -> int:
        hide_from_other_processes()
        settings = self.settings()
        if settings.apiserver_url is None:
            logger.warning(
                "No --apiserver-url: the explorer serves checks and samples and "
                "sweeps no schema reads"
            )
        explorer = ExplorerService(settings)
        server = explorer_server(
            explorer, self.arguments.listen_address, self.arguments.listen_port
        )
        try:
            server.run()
        finally:
            explorer.shutdown()
        return 0

    # The token's variable leaves the environment the workers inherit, so that
    # no call can read it back from there.
    def settings(self) -> ExplorerSettings:
        arguments = self.arguments
        token = resolve_value(arguments.service_token)
        if arguments.service_token.startswith(ENVIRONMENT_PREFIX):
            os.environ.pop(arguments.service_token[len(ENVIRONMENT_PREFIX) :], None)
        if not token:
            raise CommandErrorCode.CMD_1.exception(detail="the service token is empty")
        if arguments.max_concurrent_samples < 1:
            raise CommandErrorCode.CMD_1.exception(
                detail="--max-concurrent-samples must be at least 1"
            )
        if arguments.max_concurrent_metadata < 1:
            raise CommandErrorCode.CMD_1.exception(
                detail="--max-concurrent-metadata must be at least 1"
            )
        if not arguments.sweep_interval > 0:
            raise CommandErrorCode.CMD_1.exception(
                detail="--sweep-interval must be more than 0"
            )
        if arguments.apiserver_url is not None:
            check_apiserver_url(arguments.apiserver_url)
        return ExplorerSettings(
            token=token,
            max_concurrent_samples=arguments.max_concurrent_samples,
            max_concurrent_metadata=arguments.max_concurrent_metadata,
            logging_configuration=arguments.logging_configuration,
            apiserver_url=arguments.apiserver_url,
            sweep_interval=arguments.sweep_interval,
        )


class ExplorerServer(uvicorn.Server):
    stop: Callable[[], None]

    def __init__(self, config: uvicorn.Config, stop: Callable[[], None]) -> None:
        super().__init__(config)
        self.stop = stop

    async def shutdown(self, sockets: list[socket.socket] | None = None) -> None:
        stopping = asyncio.create_task(asyncio.to_thread(self.stop))
        await super().shutdown(sockets)
        await stopping


def explorer_server(explorer: ExplorerService, host: str, port: int) -> ExplorerServer:
    config = uvicorn.Config(
        create_app(explorer),
        host=host,
        port=port,
        workers=1,
        log_config=None,
        access_log=False,
        timeout_graceful_shutdown=GRACEFUL_SHUTDOWN_SECONDS,
    )
    return ExplorerServer(config, explorer.shutdown)


def check_apiserver_url(url: str) -> None:
    parsed = urllib.parse.urlparse(url)
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        raise CommandErrorCode.CMD_1.exception(
            detail="--apiserver-url must be an http or https URL with a host"
        )
