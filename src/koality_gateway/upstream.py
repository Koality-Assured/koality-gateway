"""Shared upstream HTTP client construction."""

from __future__ import annotations

import httpx2

from .config import GatewayConfig


def build_upstream_timeout(config: GatewayConfig) -> httpx2.Timeout:
    timeouts = config.timeouts
    return httpx2.Timeout(
        timeouts.read,
        connect=timeouts.connect,
        write=timeouts.write,
        pool=timeouts.pool,
        read=timeouts.read,
    )


def create_upstream_client(config: GatewayConfig) -> httpx2.AsyncClient:
    """Create the single worker-scoped upstream client.

    Pool limits are passed explicitly on both fields because ``httpx2.Limits``
    leaves unspecified fields as ``None``; passing only ``max_connections``
    would also raise the keepalive connection limit.
    """
    client = httpx2.AsyncClient(
        limits=httpx2.Limits(
            max_connections=config.upstream_max_connections,
            max_keepalive_connections=config.upstream_max_keepalive_connections,
        ),
        timeout=build_upstream_timeout(config),
        follow_redirects=False,
        http2=False,
        trust_env=False,
    )
    # httpx2 includes ``Connection: keep-alive`` in its default client headers.
    # Remove it so the gateway never emits a connection-scoped header upstream
    # and instead lets the HTTP/1.1 transport use its persistent default.
    client.headers.pop("connection", None)
    return client
