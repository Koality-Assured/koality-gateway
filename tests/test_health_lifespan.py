"""Health probes, lifespan client lifecycle, AST scan, and telemetry integration."""

from __future__ import annotations

import ast
import dataclasses
import signal
from pathlib import Path

import httpx2

from koality_gateway.app import create_app
from koality_gateway.config import GatewayConfig
from koality_gateway.hooks import TelemetryRecordingHook
from koality_gateway.upstream import create_upstream_client

from .support.builders import make_config, redaction_hook, route, target, telemetry_hook
from .support.mock_upstream import MockUpstream
from .support.servers import make_gateway_server, run_gateway, run_upstream

SRC_DIR = Path(__file__).resolve().parents[1] / "src" / "koality_gateway"


def simple_config(**overrides: object) -> GatewayConfig:
    return make_config(
        [route("openai", "openai/", [target("http://127.0.0.1:9/v1")])],
        **overrides,
    )


def test_ready_is_false_before_lifespan_starts() -> None:
    app = create_app(simple_config())
    assert app.state.ready is False
    readyz_route = next(r for r in app.routes if getattr(r, "path", None) == "/readyz")
    assert readyz_route is not None


async def test_readyz_returns_503_and_livez_200_before_lifespan_startup() -> None:
    app = create_app(simple_config())
    transport = httpx2.ASGITransport(app=app)
    async with httpx2.AsyncClient(transport=transport, base_url="http://test") as client:
        ready = await client.get("/readyz")
        live = await client.get("/livez")
    assert ready.status_code == 503
    assert ready.json() == {"status": "not_ready"}
    assert live.status_code == 200
    assert live.json() == {"status": "alive"}


async def test_livez_and_readyz_after_startup() -> None:
    async with run_gateway(simple_config()) as gw:
        async with httpx2.AsyncClient(base_url=gw.base_url, timeout=5.0) as client:
            live = await client.get("/livez")
            ready = await client.get("/readyz")
        assert live.status_code == 200
        assert live.json() == {"status": "alive"}
        assert ready.status_code == 200
        assert ready.json() == {"status": "ready"}
        assert gw.app.state.ready is True
    assert gw.app.state.ready is False


async def test_lifespan_creates_one_client_with_explicit_settings_and_closes_it() -> None:
    created: list[httpx2.AsyncClient] = []

    class SpyClient(httpx2.AsyncClient):
        def __init__(self, *args: object, **kwargs: object) -> None:
            super().__init__(*args, **kwargs)
            self.close_calls = 0

        async def aclose(self) -> None:
            self.close_calls += 1
            await super().aclose()

    def factory(config: GatewayConfig) -> httpx2.AsyncClient:
        client = SpyClient(
            limits=httpx2.Limits(
                max_connections=config.upstream_max_connections,
                max_keepalive_connections=config.upstream_max_keepalive_connections,
            ),
            timeout=httpx2.Timeout(
                config.timeouts.read,
                connect=config.timeouts.connect,
                write=config.timeouts.write,
                pool=config.timeouts.pool,
                read=config.timeouts.read,
            ),
            follow_redirects=False,
            http2=False,
            trust_env=False,
        )
        created.append(client)
        return client

    config = simple_config()
    async with run_gateway(config, client_factory=factory) as gw:
        assert len(created) == 1
        client = created[0]
        assert gw.app.state.gateway.client is client
        assert not client.is_closed
        async with httpx2.AsyncClient(base_url=gw.base_url, timeout=5.0) as external:
            for _ in range(3):
                response = await external.get("/livez")
                assert response.status_code == 200
        assert len(created) == 1
        assert gw.app.state.gateway.client is client

    assert len(created) == 1
    assert client.close_calls == 1
    assert client.is_closed
    assert gw.app.state.gateway.closed_at is not None
    assert gw.app.state.gateway.shutdown_started_at is not None
    assert gw.app.state.gateway.closed_at >= gw.app.state.gateway.shutdown_started_at


async def test_upstream_client_has_explicit_pool_timeout_and_transport_flags() -> None:
    config = simple_config(
        upstream={
            "max_connections": 123,
            "max_keepalive_connections": 20,
            "timeout": {"connect": 1.5, "write": 2.5, "pool": 3.5, "read": 4.5},
        }
    )
    client = create_upstream_client(config)
    try:
        assert client.timeout == httpx2.Timeout(4.5, connect=1.5, write=2.5, pool=3.5, read=4.5)
        assert client.follow_redirects is False
        assert client.trust_env is False
        pool = client._transport._pool
        assert pool._max_connections == 123
        assert pool._max_keepalive_connections == 20
        assert pool._http2 is False
    finally:
        await client.aclose()
        assert client.is_closed


async def test_upstream_client_closes_cleanly() -> None:
    client = create_upstream_client(simple_config())
    await client.aclose()
    assert client.is_closed


def test_zero_base_http_middleware_ast_scan() -> None:
    python_files = sorted(SRC_DIR.rglob("*.py"))
    assert python_files
    for path in python_files:
        source = path.read_text(encoding="utf-8")
        assert "BaseHTTPMiddleware" not in source, path
        tree = ast.parse(source)
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom):
                assert node.module != "starlette.middleware.base", path
                for alias in node.names:
                    assert alias.name != "BaseHTTPMiddleware", path
            elif isinstance(node, ast.Name):
                assert node.id != "BaseHTTPMiddleware", path
            elif isinstance(node, ast.Attribute):
                assert node.attr != "BaseHTTPMiddleware", path


def test_simulated_handle_exit_flips_readiness_immediately() -> None:
    config = simple_config()
    app, server = make_gateway_server(config)
    assert app.state.ready is False
    app.state.ready = True
    assert server.should_exit is False
    server.handle_exit(signal.SIGTERM, None)
    assert app.state.ready is False
    assert server.should_exit is True


async def test_telemetry_hook_receives_event_via_bounded_queue() -> None:
    import asyncio

    mock = MockUpstream()
    async with run_upstream(mock) as upstream_url:
        config = make_config(
            [
                route(
                    "openai",
                    "openai/",
                    [target(f"{upstream_url}/v1")],
                    hooks=["telemetry"],
                )
            ],
            hooks=[telemetry_hook("telemetry")],
        )
        async with run_gateway(config) as gw:
            async with httpx2.AsyncClient(base_url=gw.base_url, timeout=5.0) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    json={
                        "model": "openai/mock-chat",
                        "stream": True,
                        "messages": [{"role": "user", "content": "TOP-SECRET-PROMPT"}],
                    },
                )
                assert response.status_code == 200
                assert "TOP-SECRET-PROMPT" not in response.text
            hook = gw.app.state.gateway.hooks[0]
            assert isinstance(hook, TelemetryRecordingHook)
            deadline = asyncio.get_running_loop().time() + 2.0
            while not hook.events and asyncio.get_running_loop().time() < deadline:
                await asyncio.sleep(0.01)
            assert len(hook.events) == 1
            event = hook.events[0]
            assert event["event"] == "request_complete"
            assert event["route"] == "openai"
            assert event["status"] == 200
            assert event["stream"] is True
            assert event["outcome"] == "complete"
            assert "TOP-SECRET-PROMPT" not in str(event)
            assert gw.app.state.gateway.telemetry_queue is not None
            assert gw.app.state.gateway.telemetry_queue.dropped == 0


async def test_prepare_server_builds_drained_ready_app() -> None:
    config = dataclasses.replace(simple_config(), timeout_lame_duck=1)
    app, server = make_gateway_server(config)
    assert isinstance(app.state.gateway.config, GatewayConfig)
    assert server.app is app
    assert server.config.timeout_lame_duck == 1
    # Built-in hooks are constructed from config.
    hooked = make_config(
        [route("openai", "openai/", [target("http://127.0.0.1:9/v1")], hooks=["secret-redaction"])],
        hooks=[redaction_hook()],
    )
    hooked_app = create_app(hooked)
    assert len(hooked_app.state.gateway.hooks) == 1
    assert hooked_app.state.gateway.hooks[0].name == "secret-redaction"
