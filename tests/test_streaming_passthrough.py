"""Raw SSE passthrough identity, non-streaming passthrough, and fast-path checks."""

from __future__ import annotations

import httpx2

import koality_gateway.app as app_module

from .support.builders import make_config, route, target
from .support.mock_upstream import MockUpstream
from .support.servers import run_gateway, run_upstream


def edge_case_chunks() -> list[bytes]:
    return [
        b"\xef\xbb\xbfdata: caf\xc3",
        b"\xa9 \xe2\x82",
        b"\xac\r\n\r\n",
        b": keep-alive comment\r\n\r\n",
        b"data: line-one\rdata: line-two\r\r",
        b"data: lf-only\n\n",
        b'data: {"choices":[{"delta":{"content":"ok"}}]}\n\n',
        b"data: [DONE]\n\n",
    ]


async def test_raw_sse_passthrough_is_byte_identical_for_whatwg_edge_cases() -> None:
    mock = MockUpstream()
    chunks = edge_case_chunks()
    mock.queue_chat({"chunks": chunks})
    expected = b"".join(chunks)
    async with run_upstream(mock) as upstream_url:
        config = make_config([route("openai", "openai/", [target(f"{upstream_url}/v1")])])
        async with run_gateway(config) as gw:
            async with httpx2.AsyncClient(base_url=gw.base_url, timeout=5.0) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    json={"model": "openai/mock-chat", "stream": True, "messages": []},
                )
    assert response.status_code == 200
    assert response.headers["content-type"] == "text/event-stream"
    assert response.content == expected
    # Sanity checks on the fixture itself: BOM, CRLF, CR, LF, split multibyte, comment.
    assert response.content.startswith(b"\xef\xbb\xbf")
    assert b"\r\n\r\n" in response.content
    assert b"\r\r" in response.content
    assert b"\n\n" in response.content
    assert "café €".encode() in response.content
    assert b": keep-alive comment" in response.content


async def test_fast_path_does_not_instantiate_sse_parser(monkeypatch) -> None:
    instantiations = {"count": 0}
    real_parser = app_module.SSEParser

    class CountingParser(real_parser):
        def __init__(self) -> None:
            instantiations["count"] += 1
            super().__init__()

    monkeypatch.setattr(app_module, "SSEParser", CountingParser)
    mock = MockUpstream()
    chunks = edge_case_chunks()
    mock.queue_chat({"chunks": chunks})
    async with run_upstream(mock) as upstream_url:
        fast_config = make_config([route("openai", "openai/", [target(f"{upstream_url}/v1")])])
        async with run_gateway(fast_config) as gw:
            async with httpx2.AsyncClient(base_url=gw.base_url, timeout=5.0) as client:
                fast = await client.post(
                    "/v1/chat/completions",
                    json={"model": "openai/mock-chat", "stream": True, "messages": []},
                )
        assert fast.status_code == 200
        assert fast.content == b"".join(chunks)
        assert instantiations["count"] == 0

        hooked_config = make_config(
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
        async with run_gateway(hooked_config) as gw:
            async with httpx2.AsyncClient(base_url=gw.base_url, timeout=5.0) as client:
                hooked = await client.post(
                    "/v1/chat/completions",
                    json={"model": "openai/mock-chat", "stream": True, "messages": []},
                )
        assert hooked.status_code == 200
        assert instantiations["count"] == 1


async def test_non_streaming_passthrough_preserves_status_content_type_and_body() -> None:
    mock = MockUpstream()
    body = (
        b'{"id":"resp-1",  "choices":[{"index":0,"message":{"role":"assistant","content":"hi"}}]}'
    )
    mock.queue_chat(
        {
            "status": 202,
            "body": body,
            "content_type": "application/json; charset=utf-8",
            "headers": [("x-upstream-trace", "abc")],
        }
    )
    async with run_upstream(mock) as upstream_url:
        config = make_config([route("openai", "openai/", [target(f"{upstream_url}/v1")])])
        async with run_gateway(config) as gw:
            async with httpx2.AsyncClient(base_url=gw.base_url, timeout=5.0) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    json={"model": "openai/mock-chat", "stream": False, "messages": []},
                )
    assert response.status_code == 202
    assert response.content == body
    assert response.headers["content-type"] == "application/json; charset=utf-8"
    assert response.headers["x-upstream-trace"] == "abc"


async def test_non_streaming_upstream_error_status_and_body_pass_through() -> None:
    error_mock = MockUpstream()
    error_body = b'{"error":{"message":"invalid schema"}}'
    error_mock.queue_chat({"status": 422, "body": error_body, "content_type": "application/json"})
    async with run_upstream(error_mock) as error_url:
        config = make_config([route("openai", "openai/", [target(f"{error_url}/v1")])])
        async with run_gateway(config) as gw:
            async with httpx2.AsyncClient(base_url=gw.base_url, timeout=5.0) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    json={"model": "openai/mock-chat", "stream": False, "messages": []},
                )
    assert response.status_code == 422
    assert response.content == error_body
    assert response.headers["content-type"] == "application/json"
