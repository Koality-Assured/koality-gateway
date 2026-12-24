"""Pre-stream failover and no-retry-after-first-byte integration tests."""

from __future__ import annotations

import socket

import httpx2

from .support.builders import make_config, route, target
from .support.mock_upstream import MockUpstream, sse_data
from .support.servers import run_gateway, run_upstream


def unused_loopback_url() -> str:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    finally:
        sock.close()
    return f"http://127.0.0.1:{port}/v1"


def two_target_config(primary_url: str, secondary_url: str):
    return make_config(
        [
            route(
                "openai",
                "openai/",
                [target(primary_url), target(secondary_url)],
            )
        ],
        models={"mode": "synthesize", "models": []},
    )


async def test_429_on_first_target_fails_over_to_second_sse() -> None:
    primary = MockUpstream()
    secondary = MockUpstream()
    primary.queue_chat(
        {
            "status": 429,
            "json": {"error": {"message": "rate limited", "type": "rate_limit_error"}},
        }
    )
    expected = sse_data("from-secondary") + b"data: [DONE]\n\n"
    secondary.queue_chat({"chunks": [sse_data("from-secondary"), b"data: [DONE]\n\n"]})
    async with run_upstream(primary) as primary_url, run_upstream(secondary) as secondary_url:
        config = two_target_config(f"{primary_url}/v1", f"{secondary_url}/v1")
        async with run_gateway(config) as gw:
            async with httpx2.AsyncClient(base_url=gw.base_url, timeout=5.0) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    json={"model": "openai/mock-chat", "stream": True, "messages": []},
                )
        assert response.status_code == 200
        assert response.content == expected
        assert len(primary.chat_calls) == 1
        assert len(secondary.chat_calls) == 1
        assert primary.chat_calls[0].body == secondary.chat_calls[0].body


async def test_503_on_first_target_fails_over_to_second_sse() -> None:
    primary = MockUpstream()
    secondary = MockUpstream()
    primary.queue_chat({"status": 503, "json": {"error": "unavailable"}})
    expected = sse_data("recovered") + b"data: [DONE]\n\n"
    secondary.queue_chat({"chunks": [sse_data("recovered"), b"data: [DONE]\n\n"]})
    async with run_upstream(primary) as primary_url, run_upstream(secondary) as secondary_url:
        config = two_target_config(f"{primary_url}/v1", f"{secondary_url}/v1")
        async with run_gateway(config) as gw:
            async with httpx2.AsyncClient(base_url=gw.base_url, timeout=5.0) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    json={"model": "openai/mock-chat", "stream": True, "messages": []},
                )
        assert response.status_code == 200
        assert response.content == expected
        assert len(primary.chat_calls) == 1
        assert len(secondary.chat_calls) == 1


async def test_timeout_before_upstream_headers_fails_over() -> None:
    primary = MockUpstream()
    secondary = MockUpstream()
    primary.queue_chat(
        {
            "status": 200,
            "chunks": [sse_data("too-slow"), b"data: [DONE]\n\n"],
            "delay_before_headers": 0.5,
        }
    )
    expected = sse_data("fast") + b"data: [DONE]\n\n"
    secondary.queue_chat({"chunks": [sse_data("fast"), b"data: [DONE]\n\n"]})
    async with run_upstream(primary) as primary_url, run_upstream(secondary) as secondary_url:
        config = make_config(
            [
                route(
                    "openai",
                    "openai/",
                    [target(f"{primary_url}/v1"), target(f"{secondary_url}/v1")],
                )
            ],
            upstream={"timeout": {"connect": 1.0, "write": 1.0, "pool": 1.0, "read": 0.15}},
        )
        async with run_gateway(config) as gw:
            async with httpx2.AsyncClient(base_url=gw.base_url, timeout=5.0) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    json={"model": "openai/mock-chat", "stream": True, "messages": []},
                )
        assert response.status_code == 200
        assert response.content == expected
        assert len(primary.chat_calls) == 1
        assert len(secondary.chat_calls) == 1


async def test_connection_refused_fails_over() -> None:
    secondary = MockUpstream()
    expected = sse_data("after-refused") + b"data: [DONE]\n\n"
    secondary.queue_chat({"chunks": [sse_data("after-refused"), b"data: [DONE]\n\n"]})
    async with run_upstream(secondary) as secondary_url:
        config = two_target_config(unused_loopback_url(), f"{secondary_url}/v1")
        async with run_gateway(config) as gw:
            async with httpx2.AsyncClient(base_url=gw.base_url, timeout=5.0) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    json={"model": "openai/mock-chat", "stream": True, "messages": []},
                )
        assert response.status_code == 200
        assert response.content == expected
        assert len(secondary.chat_calls) == 1


async def test_400_returns_immediately_without_failover() -> None:
    primary = MockUpstream()
    secondary = MockUpstream()
    error_body = b'{"error":{"message":"bad request","type":"invalid_request_error"}}'
    primary.queue_chat({"status": 400, "body": error_body, "content_type": "application/json"})
    secondary.queue_chat({"chunks": [sse_data("should-not-run"), b"data: [DONE]\n\n"]})
    async with run_upstream(primary) as primary_url, run_upstream(secondary) as secondary_url:
        config = two_target_config(f"{primary_url}/v1", f"{secondary_url}/v1")
        async with run_gateway(config) as gw:
            async with httpx2.AsyncClient(base_url=gw.base_url, timeout=5.0) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    json={"model": "openai/mock-chat", "stream": True, "messages": []},
                )
        assert response.status_code == 400
        assert response.content == error_body
        assert response.headers["content-type"] == "application/json"
        assert len(primary.chat_calls) == 1
        assert len(secondary.chat_calls) == 0


async def test_401_does_not_failover() -> None:
    primary = MockUpstream()
    secondary = MockUpstream()
    primary.queue_chat({"status": 401, "json": {"error": {"message": "unauthorized"}}})
    async with run_upstream(primary) as primary_url, run_upstream(secondary) as secondary_url:
        config = two_target_config(f"{primary_url}/v1", f"{secondary_url}/v1")
        async with run_gateway(config) as gw:
            async with httpx2.AsyncClient(base_url=gw.base_url, timeout=5.0) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    json={"model": "openai/mock-chat", "stream": False, "messages": []},
                )
        assert response.status_code == 401
        assert len(primary.chat_calls) == 1
        assert len(secondary.chat_calls) == 0


async def test_non_streaming_failover_returns_second_target_json() -> None:
    primary = MockUpstream()
    secondary = MockUpstream()
    primary.queue_chat({"status": 429, "json": {"error": {"message": "slow down"}}})
    body = (
        b'{"id":"chatcmpl-2","choices":[{"index":0,"message":{"role":"assistant","content":"ok"}}]}'
    )
    secondary.queue_chat(
        {"status": 201, "body": body, "content_type": "application/json; charset=utf-8"}
    )
    async with run_upstream(primary) as primary_url, run_upstream(secondary) as secondary_url:
        config = two_target_config(f"{primary_url}/v1", f"{secondary_url}/v1")
        async with run_gateway(config) as gw:
            async with httpx2.AsyncClient(base_url=gw.base_url, timeout=5.0) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    json={"model": "openai/mock-chat", "stream": False, "messages": []},
                )
        assert response.status_code == 201
        assert response.content == body
        assert response.headers["content-type"] == "application/json; charset=utf-8"
        assert len(primary.chat_calls) == 1
        assert len(secondary.chat_calls) == 1


async def test_all_targets_exhausted_returns_502_json() -> None:
    primary = MockUpstream()
    secondary = MockUpstream()
    primary.queue_chat({"status": 429, "json": {"error": {"message": "limited"}}})
    secondary.queue_chat({"status": 503, "json": {"error": {"message": "down"}}})
    async with run_upstream(primary) as primary_url, run_upstream(secondary) as secondary_url:
        config = two_target_config(f"{primary_url}/v1", f"{secondary_url}/v1")
        async with run_gateway(config) as gw:
            async with httpx2.AsyncClient(base_url=gw.base_url, timeout=5.0) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    json={"model": "openai/mock-chat", "stream": True, "messages": []},
                )
        assert response.status_code == 502
        payload = response.json()
        assert payload["error"]["type"] == "gateway_upstream_error"
        assert payload["error"]["code"] == "upstream_unavailable"
        assert len(primary.chat_calls) == 1
        assert len(secondary.chat_calls) == 1


async def test_all_targets_transport_failures_return_502_json() -> None:
    config = two_target_config(unused_loopback_url(), unused_loopback_url())
    async with run_gateway(config) as gw:
        async with httpx2.AsyncClient(base_url=gw.base_url, timeout=5.0) as client:
            response = await client.post(
                "/v1/chat/completions",
                json={"model": "openai/mock-chat", "stream": True, "messages": []},
            )
    assert response.status_code == 502
    assert response.json()["error"]["code"] == "upstream_unavailable"


async def test_no_retry_after_first_downstream_byte() -> None:
    primary = MockUpstream()
    secondary = MockUpstream()
    partial_chunk = sse_data("partial-from-primary")
    primary.queue_chat(
        {
            "chunks": [partial_chunk, sse_data("never-sent")],
            "abort_after": 1,
        }
    )
    secondary.queue_chat({"chunks": [sse_data("secondary"), b"data: [DONE]\n\n"]})
    async with run_upstream(primary) as primary_url, run_upstream(secondary) as secondary_url:
        config = two_target_config(f"{primary_url}/v1", f"{secondary_url}/v1")
        async with run_gateway(config) as gw:
            async with httpx2.AsyncClient(base_url=gw.base_url, timeout=5.0) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    json={"model": "openai/mock-chat", "stream": True, "messages": []},
                )
        assert response.status_code == 200
        assert response.content == partial_chunk
        assert b"secondary" not in response.content
        assert len(primary.chat_calls) == 1
        assert len(secondary.chat_calls) == 0
        assert primary.stream_errors
