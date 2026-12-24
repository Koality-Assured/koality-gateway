"""Client disconnect cancellation and shielded upstream close tests."""

from __future__ import annotations

import asyncio
import time

import httpx2
import pytest

from koality_gateway.app import close_shielded

from .support.builders import make_config, route, target
from .support.mock_upstream import MockUpstream, sse_data
from .support.servers import run_gateway, run_upstream


async def test_client_disconnect_cancels_upstream_within_100ms() -> None:
    mock = MockUpstream()
    mock.queue_chat(
        {
            "chunks": [sse_data("first-chunk")],
            "hang": True,
            "ping_interval": 0.2,
        }
    )
    async with run_upstream(mock) as upstream_url:
        config = make_config([route("openai", "openai/", [target(f"{upstream_url}/v1")])])
        async with run_gateway(config) as gw:
            async with httpx2.AsyncClient(base_url=gw.base_url, timeout=10.0) as client:
                async with client.stream(
                    "POST",
                    "/v1/chat/completions",
                    json={"model": "openai/mock-chat", "stream": True, "messages": []},
                ) as response:
                    assert response.status_code == 200
                    received = bytearray()
                    async for chunk in response.aiter_bytes():
                        received.extend(chunk)
                        if sse_data("first-chunk") in received:
                            break
                    assert sse_data("first-chunk") in received
                    started = time.monotonic()
                # Context exit closed the downstream client connection.
                assert mock.disconnect_event is not None
                await asyncio.wait_for(mock.disconnect_event.wait(), timeout=1.0)
                elapsed = mock.disconnected_at - started
                assert mock.disconnected_at is not None
                assert elapsed < 0.1, f"upstream cancellation took {elapsed:.3f}s"
    assert gw.app.state.ready is False


async def test_client_disconnect_during_hooked_stream_cancels_upstream() -> None:
    mock = MockUpstream()
    mock.queue_chat(
        {
            "chunks": [sse_data("hook-first")],
            "hang": True,
            "ping_interval": 0.2,
        }
    )
    async with run_upstream(mock) as upstream_url:
        config = make_config(
            [
                route(
                    "openai",
                    "openai/",
                    [target(f"{upstream_url}/v1")],
                    hooks=["secret-redaction"],
                )
            ],
            hooks=[{"name": "secret-redaction", "type": "secret-redaction"}],
        )
        async with run_gateway(config) as gw:
            async with httpx2.AsyncClient(base_url=gw.base_url, timeout=10.0) as client:
                async with client.stream(
                    "POST",
                    "/v1/chat/completions",
                    json={"model": "openai/mock-chat", "stream": True, "messages": []},
                ) as response:
                    assert response.status_code == 200
                    # Held content is not emitted yet because of the holdback window.
                    started = time.monotonic()
                assert mock.disconnect_event is not None
                await asyncio.wait_for(mock.disconnect_event.wait(), timeout=1.0)
                elapsed = mock.disconnected_at - started
                assert elapsed < 0.1, f"upstream cancellation took {elapsed:.3f}s"


async def test_close_shielded_closes_response() -> None:
    closed = False

    class FakeResponse:
        async def aclose(self) -> None:
            nonlocal closed
            closed = True

    await close_shielded(FakeResponse())  # type: ignore[arg-type]
    assert closed is True


async def test_close_shielded_runs_in_finally_under_cancellation() -> None:
    closed = asyncio.Event()

    class SlowFakeResponse:
        async def aclose(self) -> None:
            await asyncio.sleep(0.01)
            closed.set()

    async def worker() -> None:
        fake = SlowFakeResponse()
        try:
            await asyncio.sleep(10)
        finally:
            await close_shielded(fake)  # type: ignore[arg-type]

    task = asyncio.create_task(worker())
    await asyncio.sleep(0.02)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert closed.is_set()
