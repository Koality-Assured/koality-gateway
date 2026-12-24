"""Test harnesses that run real Uvicorn servers on loopback ephemeral ports."""

from __future__ import annotations

import asyncio
import threading
import time
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass

import httpx2
import uvicorn
from fastapi import FastAPI

from koality_gateway.app import create_app
from koality_gateway.config import GatewayConfig
from koality_gateway.hooks import Hook
from koality_gateway.server import GatewayServer, build_uvicorn_config

from .mock_upstream import MockUpstream


@dataclass
class GatewayHarness:
    app: FastAPI
    server: GatewayServer
    task: asyncio.Task[None]
    base_url: str
    port: int


async def _wait_started(
    server: uvicorn.Server,
    task: asyncio.Task[None],
    *,
    max_wait: float = 5.0,
) -> int:
    deadline = time.monotonic() + max_wait
    while not server.started:
        if task.done():
            task.result()
            raise TimeoutError("server task finished before startup")
        if time.monotonic() > deadline:
            raise TimeoutError("server did not start in time")
        await asyncio.sleep(0.01)
    sockets = server.servers[0].sockets
    assert sockets is not None
    return int(sockets[0].getsockname()[1])


async def _stop_async(server: uvicorn.Server, task: asyncio.Task[None]) -> None:
    server.should_exit = True
    try:
        await asyncio.wait_for(task, timeout=5.0)
    except TimeoutError:
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task
        raise


def make_gateway_server(
    config: GatewayConfig,
    *,
    client_factory: Callable[[GatewayConfig], httpx2.AsyncClient] | None = None,
    custom_hooks: list[Hook] | None = None,
    host: str = "127.0.0.1",
    port: int = 0,
) -> tuple[FastAPI, GatewayServer]:
    app = create_app(config, client_factory=client_factory, custom_hooks=custom_hooks)
    uvicorn_config = build_uvicorn_config(app, config, host=host, port=port)
    server = GatewayServer(uvicorn_config, app=app)
    return app, server


@asynccontextmanager
async def run_upstream(mock: MockUpstream, *, host: str = "127.0.0.1") -> AsyncIterator[str]:
    config = uvicorn.Config(
        mock,
        host=host,
        port=0,
        http="h11",
        loop="asyncio",
        ws="none",
        lifespan="off",
        log_level="critical",
        access_log=False,
    )
    server = uvicorn.Server(config)
    task = asyncio.create_task(server.serve())
    try:
        port = await _wait_started(server, task)
        yield f"http://{host}:{port}"
    finally:
        await _stop_async(server, task)


@asynccontextmanager
async def run_gateway(
    config: GatewayConfig,
    *,
    client_factory: Callable[[GatewayConfig], httpx2.AsyncClient] | None = None,
    custom_hooks: list[Hook] | None = None,
    host: str = "127.0.0.1",
) -> AsyncIterator[GatewayHarness]:
    app, server = make_gateway_server(
        config,
        client_factory=client_factory,
        custom_hooks=custom_hooks,
        host=host,
        port=0,
    )
    task = asyncio.create_task(server.serve())
    try:
        port = await _wait_started(server, task)
        yield GatewayHarness(
            app=app,
            server=server,
            task=task,
            base_url=f"http://{host}:{port}",
            port=port,
        )
    finally:
        await _stop_async(server, task)


class ThreadedServer:
    """Runs a Uvicorn server's asyncio loop in a background thread."""

    def __init__(self, server: uvicorn.Server) -> None:
        self.server = server
        self.loop = asyncio.new_event_loop()
        self.error: BaseException | None = None
        self.thread = threading.Thread(target=self._run, daemon=True)

    def _run(self) -> None:
        asyncio.set_event_loop(self.loop)
        try:
            self.loop.run_until_complete(self.server.serve())
        except BaseException as exc:
            self.error = exc
        finally:
            self.loop.close()

    def start(self, timeout: float = 5.0) -> int:
        self.thread.start()
        deadline = time.monotonic() + timeout
        while not self.server.started:
            if self.error is not None:
                raise self.error
            if time.monotonic() > deadline:
                raise TimeoutError("threaded server did not start in time")
            time.sleep(0.01)
        sockets = self.server.servers[0].sockets
        assert sockets is not None
        return int(sockets[0].getsockname()[1])

    def stop(self, timeout: float = 5.0) -> None:
        self.server.should_exit = True
        self.thread.join(timeout)
        if self.thread.is_alive():
            raise TimeoutError("threaded server did not stop in time")
        if self.error is not None:
            raise self.error


def start_upstream_thread(
    mock: MockUpstream, *, host: str = "127.0.0.1"
) -> tuple[ThreadedServer, str]:
    config = uvicorn.Config(
        mock,
        host=host,
        port=0,
        http="h11",
        loop="asyncio",
        ws="none",
        lifespan="off",
        log_level="critical",
        access_log=False,
    )
    threaded = ThreadedServer(uvicorn.Server(config))
    port = threaded.start()
    return threaded, f"http://{host}:{port}"


def start_gateway_thread(
    config: GatewayConfig,
    *,
    custom_hooks: list[Hook] | None = None,
    host: str = "127.0.0.1",
    port: int = 0,
) -> tuple[ThreadedServer, FastAPI, GatewayServer, str]:
    app, server = make_gateway_server(config, custom_hooks=custom_hooks, host=host, port=port)
    threaded = ThreadedServer(server)
    bound_port = threaded.start()
    return threaded, app, server, f"http://{host}:{bound_port}"
