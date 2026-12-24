"""Uvicorn server subclass with signal-time readiness drain, plus factory wiring."""

from __future__ import annotations

import importlib
import logging
import sys
from typing import Any

import uvicorn
from fastapi import FastAPI

from .config import GatewayConfig, is_loopback_host, validate_bind
from .upstream import create_upstream_client

logger = logging.getLogger("koality_gateway.server")


def select_loop() -> str:
    """Return an explicit Uvicorn loop name for the current platform."""
    if sys.platform.startswith("win"):
        return "asyncio"
    try:
        importlib.import_module("uvloop")
    except ImportError:
        return "asyncio"
    return "uvloop"


class GatewayServer(uvicorn.Server):
    """Flip shared readiness false before Uvicorn begins shutdown/draining.

    Uvicorn 0.58 calls ``lifespan.shutdown()`` only after in-flight requests
    finish draining, so readiness cannot be flipped from lifespan shutdown.
    ``handle_exit`` runs as the signal handler and flips ``app.state.ready``
    before delegating to Uvicorn's default exit handling.
    """

    def __init__(self, config: uvicorn.Config, *, app: FastAPI | None = None) -> None:
        super().__init__(config)
        self.app = app

    def handle_exit(self, sig: int, frame: Any) -> None:
        if self.app is not None:
            self.app.state.ready = False
        super().handle_exit(sig, frame)


def build_uvicorn_config(
    app: FastAPI,
    config: GatewayConfig,
    *,
    host: str | None = None,
    port: int | None = None,
) -> uvicorn.Config:
    """Build an explicit Uvicorn config for deterministic POC behavior."""
    return uvicorn.Config(
        app,
        host=config.host if host is None else host,
        port=config.port if port is None else port,
        http="h11",
        loop=select_loop(),
        ws="none",
        lifespan="on",
        proxy_headers=True,
        forwarded_allow_ips=config.forwarded_allow_ips,
        timeout_graceful_shutdown=config.timeout_graceful_shutdown,
        timeout_lame_duck=config.timeout_lame_duck,
        log_level=config.log_level,
        access_log=config.access_log,
    )


def prepare_server(
    config: GatewayConfig,
    *,
    client_factory: Any = None,
) -> tuple[FastAPI, GatewayServer]:
    """Validate bind policy, build the app and the custom Uvicorn server."""
    from .app import create_app

    validate_bind(config)
    # Reached with a non-loopback host only when the explicit POC opt-in is set.
    if not is_loopback_host(config.host):
        logger.warning(
            "POC warning: binding an unauthenticated gateway to non-loopback host %s; "
            "use only behind a loopback port mapping or in an isolated demo network",
            config.host,
        )
    app = create_app(config, client_factory=client_factory or create_upstream_client)
    server = GatewayServer(build_uvicorn_config(app, config), app=app)
    return app, server
