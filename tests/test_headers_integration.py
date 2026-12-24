"""Integration tests for header sanitization at the upstream/downstream boundaries."""

from __future__ import annotations

import httpx2

from .support.builders import make_config, route, target
from .support.mock_upstream import MockUpstream
from .support.servers import run_gateway, run_upstream


async def test_hop_by_hop_connection_listed_and_inbound_credentials_never_reach_upstream(
    monkeypatch,
) -> None:
    mock = MockUpstream()
    monkeypatch.setenv("MOCK_UPSTREAM_KEY", "upstream-secret-value")
    async with run_upstream(mock) as upstream_url:
        config = make_config(
            [
                route(
                    "openai",
                    "openai/",
                    [target(f"{upstream_url}/v1", api_key_env="MOCK_UPSTREAM_KEY")],
                )
            ]
        )
        async with run_gateway(config) as gw:
            async with httpx2.AsyncClient(base_url=gw.base_url, timeout=5.0) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    json={"model": "openai/mock-chat", "stream": True, "messages": []},
                    headers=[
                        ("Authorization", "Bearer client-secret"),
                        ("X-Api-Key", "client-key"),
                        ("X-Goog-Api-Key", "client-google"),
                        (
                            "Connection",
                            "keep-alive, X-Smuggle, Authorization, X-Api-Key",
                        ),
                        ("connection", "X-Other , x-another"),
                        ("X-Smuggle", "leak-1"),
                        ("X-Other", "leak-2"),
                        ("x-another", "leak-3"),
                        ("Keep-Alive", "timeout=5"),
                        ("TE", "trailers"),
                        ("Upgrade", "websocket"),
                        ("Proxy-Authorization", "Basic ZmFrZTpmYWtl"),
                        ("X-Keep", "visible"),
                        ("X-Custom", "value"),
                    ],
                )
        assert response.status_code == 200
        assert len(mock.chat_calls) == 1
        call = mock.chat_calls[0]
        headers_dict: dict[str, list[str]] = {}
        for name, value in call.headers:
            headers_dict.setdefault(name, []).append(value)
        assert headers_dict.get("authorization") == ["Bearer upstream-secret-value"]
        for forbidden in (
            "x-smuggle",
            "x-other",
            "x-another",
            "x-api-key",
            "x-goog-api-key",
            "keep-alive",
            "te",
            "upgrade",
            "proxy-authorization",
            "connection",
            "transfer-encoding",
        ):
            assert forbidden not in headers_dict, forbidden
        assert headers_dict.get("x-keep") == ["visible"]
        assert headers_dict.get("x-custom") == ["value"]
        assert headers_dict.get("accept-encoding") == ["identity"]
        assert headers_dict.get("content-type") == ["application/json"]
        assert "client-secret" not in str(call.headers)
        assert "client-key" not in str(call.headers)
        assert "client-google" not in str(call.headers)


async def test_no_target_credential_means_no_authorization_header_at_all() -> None:
    mock = MockUpstream()
    async with run_upstream(mock) as upstream_url:
        config = make_config(
            [
                route(
                    "ollama",
                    "ollama/",
                    [target(f"{upstream_url}/v1")],
                )
            ]
        )
        async with run_gateway(config) as gw:
            async with httpx2.AsyncClient(base_url=gw.base_url, timeout=5.0) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    json={"model": "ollama/mock-chat", "stream": True, "messages": []},
                    headers={"authorization": "Bearer client-secret"},
                )
        assert response.status_code == 200
        assert mock.chat_calls[0].header_values("authorization") == []


async def test_missing_upstream_credential_env_returns_503_without_contacting_upstream(
    monkeypatch,
) -> None:
    monkeypatch.delenv("MOCK_UPSTREAM_KEY", raising=False)
    mock = MockUpstream()
    async with run_upstream(mock) as upstream_url:
        config = make_config(
            [
                route(
                    "openai",
                    "openai/",
                    [target(f"{upstream_url}/v1", api_key_env="MOCK_UPSTREAM_KEY")],
                )
            ]
        )
        async with run_gateway(config) as gw:
            async with httpx2.AsyncClient(base_url=gw.base_url, timeout=5.0) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    json={"model": "openai/mock-chat", "stream": True, "messages": []},
                )
        assert response.status_code == 503
        payload = response.json()
        assert payload["error"]["type"] == "gateway_upstream_error"
        assert payload["error"]["code"] == "upstream_credential_unavailable"
        assert len(mock.chat_calls) == 0


async def test_upstream_response_headers_are_sanitized_non_streaming() -> None:
    mock = MockUpstream()
    mock.queue_chat(
        {
            "status": 200,
            "body": b'{"ok":true}',
            "content_type": "application/json",
            "headers": [
                ("connection", "x-hop-close"),
                ("x-hop-close", "drop"),
                ("x-visible", "yes"),
                ("content-encoding", "identity"),
            ],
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
    assert response.status_code == 200
    assert response.content == b'{"ok":true}'
    assert response.headers["content-type"] == "application/json"
    assert response.headers["x-visible"] == "yes"
    assert "x-hop-close" not in response.headers
    assert "connection" not in response.headers
    assert "content-encoding" not in response.headers
    assert int(response.headers["content-length"]) == len(b'{"ok":true}')


async def test_upstream_response_headers_are_sanitized_streaming() -> None:
    mock = MockUpstream()
    mock.queue_chat(
        {
            "status": 200,
            "content_type": "text/event-stream; charset=utf-8",
            "chunks": [b"data: hello\n\n", b"data: [DONE]\n\n"],
            "headers": [
                ("connection", "x-hop-close"),
                ("x-hop-close", "drop"),
                ("x-visible", "yes"),
                ("content-encoding", "identity"),
            ],
        }
    )
    async with run_upstream(mock) as upstream_url:
        config = make_config([route("openai", "openai/", [target(f"{upstream_url}/v1")])])
        async with run_gateway(config) as gw:
            async with httpx2.AsyncClient(base_url=gw.base_url, timeout=5.0) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    json={"model": "openai/mock-chat", "stream": True, "messages": []},
                )
    assert response.status_code == 200
    assert response.content == b"data: hello\n\ndata: [DONE]\n\n"
    assert response.headers["content-type"] == "text/event-stream; charset=utf-8"
    assert response.headers["x-visible"] == "yes"
    assert "x-hop-close" not in response.headers
    assert "connection" not in response.headers
    assert "content-encoding" not in response.headers
    assert "content-length" not in response.headers


async def test_repeated_set_cookie_response_headers_preserved_non_streaming() -> None:
    mock = MockUpstream()
    cookies = [
        "session=one; Path=/; Expires=Wed, 21 Oct 2026 07:28:00 GMT",
        "theme=dark; HttpOnly",
    ]
    mock.queue_chat(
        {
            "status": 200,
            "body": b'{"ok":true}',
            "content_type": "application/json",
            "headers": [
                ("set-cookie", cookies[0]),
                ("set-cookie", cookies[1]),
                ("connection", "x-hop-close"),
                ("x-hop-close", "drop"),
                ("content-encoding", "identity"),
                ("x-visible", "yes"),
            ],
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
    assert response.status_code == 200
    assert response.content == b'{"ok":true}'
    assert response.headers.get_list("set-cookie") == cookies
    assert response.headers["content-type"] == "application/json"
    assert int(response.headers["content-length"]) == len(b'{"ok":true}')
    assert response.headers["x-visible"] == "yes"
    assert "x-hop-close" not in response.headers
    assert "connection" not in response.headers
    assert "content-encoding" not in response.headers


async def test_repeated_set_cookie_response_headers_preserved_streaming() -> None:
    mock = MockUpstream()
    cookies = [
        "session=one; Path=/; Expires=Wed, 21 Oct 2026 07:28:00 GMT",
        "theme=dark; HttpOnly",
    ]
    mock.queue_chat(
        {
            "status": 200,
            "content_type": "text/event-stream; charset=utf-8",
            "chunks": [b"data: hello\n\n", b"data: [DONE]\n\n"],
            "headers": [
                ("set-cookie", cookies[0]),
                ("set-cookie", cookies[1]),
                ("connection", "x-hop-close"),
                ("x-hop-close", "drop"),
                ("content-encoding", "identity"),
                ("x-visible", "yes"),
            ],
        }
    )
    async with run_upstream(mock) as upstream_url:
        config = make_config([route("openai", "openai/", [target(f"{upstream_url}/v1")])])
        async with run_gateway(config) as gw:
            async with httpx2.AsyncClient(base_url=gw.base_url, timeout=5.0) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    json={"model": "openai/mock-chat", "stream": True, "messages": []},
                )
    assert response.status_code == 200
    assert response.content == b"data: hello\n\ndata: [DONE]\n\n"
    assert response.headers.get_list("set-cookie") == cookies
    assert response.headers["content-type"] == "text/event-stream; charset=utf-8"
    assert "content-length" not in response.headers
    assert response.headers["x-visible"] == "yes"
    assert "x-hop-close" not in response.headers
    assert "connection" not in response.headers
    assert "content-encoding" not in response.headers
