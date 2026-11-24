#
# Copyright 2026 Tabsdata Inc.
#

from __future__ import annotations

import asyncio
import functools
import hmac
import logging
from collections.abc import AsyncIterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path

from fastapi import APIRouter, Depends, FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse, Response
from pydantic import ValidationError

from tabsdatak.server._tdrunner.explorer._handlers.connection.calls import (
    CheckRequest,
    ExplorerCall,
    MetadataRead,
    SampleRequest,
)
from tabsdatak.server._tdrunner.explorer._handlers.connection.sweep import (
    Apiserver,
    Sweep,
)
from tabsdatak.server._tdrunner.explorer._handlers.connection.worker import (
    Answer,
    Prepare,
    Stopping,
    Worker,
    WorkerPool,
)

logger = logging.getLogger(__name__)

BEARER = "Bearer "
RETRY_AFTER_SECONDS = 1
RECYCLE_AFTER_CALLS = 100
DEFAULT_SWEEP_INTERVAL_SECONDS = 5.0


@dataclass(frozen=True)
class ExplorerSettings:
    token: str
    max_concurrent_samples: int
    max_concurrent_metadata: int
    logging_configuration: Path | None = None
    apiserver_url: str | None = None
    sweep_interval: float = DEFAULT_SWEEP_INTERVAL_SECONDS


def stopping() -> JSONResponse:
    return JSONResponse(
        {"detail": "The explorer is stopping."},
        status_code=503,
        headers={"Retry-After": str(RETRY_AFTER_SECONDS)},
    )


class ExplorerService:
    settings: ExplorerSettings
    samples: WorkerPool
    executor: ThreadPoolExecutor
    running: int
    metadata: WorkerPool
    sweep: Sweep | None
    stopping: bool

    def __init__(
        self, settings: ExplorerSettings, prepare: Prepare | None = None
    ) -> None:
        self.settings = settings
        start = functools.partial(
            Worker.start,
            logging_configuration=settings.logging_configuration,
            prepare=prepare,
        )
        self.samples = WorkerPool(
            "samples",
            settings.max_concurrent_samples,
            RECYCLE_AFTER_CALLS,
            start,
        )
        self.executor = ThreadPoolExecutor(
            max_workers=settings.max_concurrent_samples,
            thread_name_prefix="explorer-samples",
        )
        self.running = 0
        self.metadata = WorkerPool(
            "metadata",
            settings.max_concurrent_metadata,
            1,
            start,
        )
        self.sweep = None
        if settings.apiserver_url is not None:
            self.sweep = Sweep(
                Apiserver(settings.apiserver_url, settings.token),
                self.read,
                settings.max_concurrent_metadata,
                settings.sweep_interval,
            )
        self.stopping = False

    def authorized(self, authorization: str) -> bool:
        if not authorization.startswith(BEARER):
            return False
        return hmac.compare_digest(
            authorization[len(BEARER) :].encode(),
            self.settings.token.encode(),
        )

    def read(self, read: MetadataRead) -> Answer:
        return self.metadata.call(read)

    def start(self) -> None:
        self.samples.warm()
        if self.sweep is not None:
            self.metadata.warm()
            self.sweep.start()

    def shutdown(self) -> None:
        if self.stopping:
            return
        self.stopping = True
        if self.sweep is not None:
            self.sweep.shutdown()
        self.samples.shutdown()
        self.executor.shutdown(wait=False)
        self.metadata.shutdown()
        if self.sweep is not None:
            self.sweep.join()

    # Taking a slot must not await between the check and the increment: the
    # event loop is what keeps two calls from taking the last slot together.
    async def serve(self, call: ExplorerCall) -> Response:
        if self.stopping:
            return stopping()
        if self.running >= self.samples.limit:
            return JSONResponse(
                {
                    "detail": "The explorer is at its limit of concurrent samples "
                    "and checks."
                },
                status_code=429,
                headers={"Retry-After": str(RETRY_AFTER_SECONDS)},
            )
        self.running += 1
        try:
            answer = await asyncio.get_running_loop().run_in_executor(
                self.executor,
                self.samples.call,
                call,
            )
        except Stopping:
            return stopping()
        finally:
            self.running -= 1
        if answer.reported is None:
            logger.info(f"The {call.kind.value} call {answer.status}")
        else:
            logger.info(
                f"The {call.kind.value} call ran and reports: {answer.reported}"
            )
        return Response(answer.content, media_type="application/json")


router = APIRouter()


def service(request: Request) -> ExplorerService:
    return request.app.state.explorer


def caller(request: Request, current: ExplorerService = Depends(service)):
    if not current.authorized(request.headers.get("Authorization", "")):
        raise HTTPException(
            status_code=401,
            detail="The bearer is not the explorer's service token.",
            headers={"WWW-Authenticate": "Bearer"},
        )
    return current


@router.get("/health")
async def health(current: ExplorerService = Depends(service)) -> JSONResponse:
    if current.stopping:
        return JSONResponse({"status": "stopping"}, status_code=503)
    return JSONResponse({"status": "ok"})


# The body is read only once the caller is authorized, and an invalid one is
# answered without its input, which carries the secrets.
async def serve(
    request: Request, current: ExplorerService, model: type[ExplorerCall]
) -> Response:
    try:
        call = model.model_validate_json(await request.body())
    except ValidationError as error:
        problems = error.errors(include_url=False, include_input=False)
        return JSONResponse(
            {
                "detail": [
                    {"loc": list(problem["loc"]), "msg": problem["msg"]}
                    for problem in problems
                ]
            },
            status_code=422,
        )
    return await current.serve(call)


@router.post("/check")
async def check(
    request: Request, current: ExplorerService = Depends(caller)
) -> Response:
    return await serve(request, current, CheckRequest)


@router.post("/sample")
async def sample(
    request: Request, current: ExplorerService = Depends(caller)
) -> Response:
    return await serve(request, current, SampleRequest)


def create_app(current: ExplorerService) -> FastAPI:
    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        current.start()
        try:
            yield
        finally:
            current.shutdown()

    app = FastAPI(
        title="Tabsdata connection explorer",
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
        lifespan=lifespan,
    )
    app.state.explorer = current
    app.include_router(router)
    return app
