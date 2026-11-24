#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

from tabsdatak._logging import setup_logging
from tabsdatak.server._tdrunner.explorer.commands.explorer.options import (
    ConnectionExplorerArguments,
)
from tabsdatak.server._tdrunner.explorer.commands.explorer.runner import (
    ConnectionExplorerRunner,
)
from tabsdatak.server._tdrunner.function._commons.run.arguments import (
    ArgumentsParser,
)
from tabsdatak.server._tdrunner.function._commons.run.command import command
from tabsdatak.server._tdrunner.function._commons.run.version import version

VERSION = version()
GENERATION = 2
INFORMATION = (
    "connection-explorer — serve connection checks and samples, sweep schema reads"
)
MANUAL = (
    "connection-explorer --listen-port <PORT> --service-token <TOKEN> "
    "[--listen-address <ADDRESS>] [--max-concurrent-samples <N>] "
    "[--max-concurrent-metadata <N>] [--apiserver-url <URL>] "
    "[--sweep-interval <SECONDS>] [--logging-configuration <PATH>]\n\n"
    "Serves POST /check and POST /sample, which check, or sample the entities "
    "of, the connection the call carries, with that call's secret values and "
    "nothing from the environment, and answer the outcome with those values "
    "scrubbed; and GET /health. Every call presents --service-token as its "
    "bearer. Past --max-concurrent-samples running samples and checks, a call "
    "is answered 429. With --apiserver-url, a sweep asks the apiserver for the "
    "connection most due a schema read whenever fewer than "
    "--max-concurrent-metadata reads run, reads its entities and stores the "
    "outcome back, presenting --service-token; with nothing due, or the "
    "apiserver unreachable or refusing the token, it asks again after "
    "--sweep-interval seconds, backing off up to a minute while it fails. Each "
    "call or read runs in a worker process that is kept for later checks and "
    "samples, and replaced after a schema read. A call that outlives its "
    "timeout is answered as timed out and its worker killed; a worker that "
    "dies mid-call fails that call only. On Linux, the service and its "
    "workers are not dumpable, so no other process of the same user reads "
    "their environment, memory or open files under /proc. Workers and the "
    "sweep stop with the service."
)


def build_command_parser() -> ArgumentsParser:
    return ConnectionExplorerArguments.parser(
        program="connection-explorer",
        description="Serve connection checks and samples, and sweep schema reads.",
        version=VERSION,
        information=INFORMATION,
        manual=MANUAL,
    )


@command(name="td-connection-explorer", parser=build_command_parser, reports=False)
def main(arguments: ConnectionExplorerArguments) -> int:
    setup_logging(arguments.logging_configuration)
    return ConnectionExplorerRunner(arguments).run()


if __name__ == "__main__":
    import sys

    sys.exit(main())
