"""Integration tests for /v1/models and /v1/chat/completions routing."""

from __future__ import annotations

import httpx2
import orjson

from .support.builders import make_config, route, target
from .support.mock_upstream import MockUpstream
from .support.servers import run_gateway, run_upstream


async def test_longest_prefix_selection_and_model_prefix_stripping(monkeypatch) -> None:
    mock_a = MockUpstream()
    mock_b = MockUpstream()
    async with run_upstream(mock_a) as upstream_a, run_upstream(mock_b) as upstream_b:
        config = make_config(
            [
                route("openai", "openai/", [target(f"{upstream_a}/v1")]),
                route("openai-special", "openai/special-", [target(f"{upstream_b}/v1")]),
                route("ollama", "ollama/", [target(f"{upstream_b}/v1")]),
            ],
            models={"mode": "synthesize", "models": ["openai/mock-chat", "ollama/mock-chat"]},
        )
        async with run_gateway(config) as gw:
            async with httpx2.AsyncClient(base_url=gw.base_url, timeout=5.0) as client:
                special = await client.post(
                    "/v1/chat/completions",
                    json={
                        "model": "openai/special-model",
                        "stream": True,
                        "messages": [{"role": "user", "content": "hi"}],
                    },
                )
                assert special.status_code == 200
                assert special.headers["content-type"].startswith("text/event-stream")
                assert len(mock_b.chat_calls) == 1
                assert len(mock_a.chat_calls) == 0
                special_body = mock_b.chat_calls[0].json()
                assert special_body["model"] == "model"
                assert special_body["messages"] == [{"role": "user", "content": "hi"}]

                normal = await client.post(
                    "/v1/chat/completions",
                    json={"model": "openai/gpt-mock", "stream": True, "messages": []},
                )
                assert normal.status_code == 200
                assert len(mock_a.chat_calls) == 1
                assert len(mock_b.chat_calls) == 1
                assert mock_a.chat_calls[0].json()["model"] == "gpt-mock"

                ollama = await client.post(
                    "/v1/chat/completions",
                    json={"model": "ollama/llama-mock", "stream": True, "messages": []},
                )
                assert ollama.status_code == 200
                assert len(mock_b.chat_calls) == 2
                assert mock_b.chat_calls[1].json()["model"] == "llama-mock"
                assert mock_a.chat_calls[0].path == "/v1/chat/completions"
                assert mock_b.chat_calls[0].path == "/v1/chat/completions"


async def test_no_strip_prefix_forwards_exact_original_body_bytes() -> None:
    mock = MockUpstream()
    async with run_upstream(mock) as upstream_url:
        config = make_config(
            [route("raw", "raw/", [target(f"{upstream_url}/v1")], strip_prefix=False)]
        )
        original = (
            b'{"model": "raw/model-x",  "stream": false, "messages": [ ], "temperature": 0.5}'
        )
        async with run_gateway(config) as gw:
            async with httpx2.AsyncClient(base_url=gw.base_url, timeout=5.0) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    content=original,
                    headers={"content-type": "application/json"},
                )
        assert response.status_code == 200
        assert len(mock.chat_calls) == 1
        assert mock.chat_calls[0].body == original
        assert mock.chat_calls[0].header_values("content-type") == ["application/json"]


async def test_strip_prefix_true_rewrites_only_model_and_forwarding_parses_fields() -> None:
    mock = MockUpstream()
    mock.queue_chat(
        {
            "status": 200,
            "body": b'{"id":"x","choices":[{"index":0,"message":{"content":"ok"}}]}',
            "content_type": "application/json; charset=utf-8",
        }
    )
    async with run_upstream(mock) as upstream_url:
        config = make_config([route("openai", "openai/", [target(f"{upstream_url}/v1")])])
        original = (
            b'{"model": "openai/mock-chat", "stream": false, '
            b'"messages": [{"role":"user","content":"hello"}], "extra": 7}'
        )
        async with run_gateway(config) as gw:
            async with httpx2.AsyncClient(base_url=gw.base_url, timeout=5.0) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    content=original,
                    headers={"content-type": "application/json"},
                )
        assert response.status_code == 200
        assert response.headers["content-type"] == "application/json; charset=utf-8"
        assert response.content == b'{"id":"x","choices":[{"index":0,"message":{"content":"ok"}}]}'
        forwarded = mock.chat_calls[0].json()
        assert forwarded["model"] == "mock-chat"
        assert forwarded["messages"] == [{"role": "user", "content": "hello"}]
        assert forwarded["extra"] == 7
        assert forwarded["stream"] is False


async def test_unmatched_model_returns_openai_404_json() -> None:
    mock = MockUpstream()
    async with run_upstream(mock) as upstream_url:
        config = make_config([route("openai", "openai/", [target(f"{upstream_url}/v1")])])
        async with run_gateway(config) as gw:
            async with httpx2.AsyncClient(base_url=gw.base_url, timeout=5.0) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    json={"model": "other/model", "messages": []},
                )
        assert response.status_code == 404
        payload = response.json()
        assert payload["error"]["type"] == "invalid_request_error"
        assert payload["error"]["code"] == "model_not_found"
        assert "other/model" in payload["error"]["message"]
        assert len(mock.chat_calls) == 0


async def test_invalid_request_bodies_return_400_json() -> None:
    mock = MockUpstream()
    async with run_upstream(mock) as upstream_url:
        config = make_config([route("openai", "openai/", [target(f"{upstream_url}/v1")])])
        async with run_gateway(config) as gw:
            async with httpx2.AsyncClient(base_url=gw.base_url, timeout=5.0) as client:
                invalid_json = await client.post(
                    "/v1/chat/completions",
                    content=b"{not-json",
                    headers={"content-type": "application/json"},
                )
                not_object = await client.post(
                    "/v1/chat/completions",
                    json=["not", "an", "object"],
                )
                missing_model = await client.post(
                    "/v1/chat/completions",
                    json={"messages": []},
                )
                bad_model = await client.post(
                    "/v1/chat/completions",
                    json={"model": 5},
                )
        assert invalid_json.status_code == 400
        assert invalid_json.json()["error"]["code"] == "invalid_json"
        assert not_object.status_code == 400
        assert not_object.json()["error"]["code"] == "invalid_request"
        assert missing_model.status_code == 400
        assert missing_model.json()["error"]["code"] == "invalid_model"
        assert bad_model.status_code == 400
        assert bad_model.json()["error"]["code"] == "invalid_model"
        assert len(mock.chat_calls) == 0


async def test_models_synthesize_openai_list_shape() -> None:
    config = make_config(
        [route("openai", "openai/", [target("http://127.0.0.1:9/v1")])],
        models={"mode": "synthesize", "models": ["openai/mock-chat", "ollama/mock-chat"]},
    )
    async with run_gateway(config) as gw:
        async with httpx2.AsyncClient(base_url=gw.base_url, timeout=5.0) as client:
            response = await client.get("/v1/models")
            empty_config = make_config(
                [route("openai", "openai/", [target("http://127.0.0.1:9/v1")])],
                models={"mode": "synthesize", "models": []},
            )
    assert response.status_code == 200
    payload = response.json()
    assert payload["object"] == "list"
    assert payload["has_more"] is False
    assert payload["first_id"] == "openai/mock-chat"
    assert payload["last_id"] == "ollama/mock-chat"
    assert [item["id"] for item in payload["data"]] == [
        "openai/mock-chat",
        "ollama/mock-chat",
    ]
    assert all(item["object"] == "model" for item in payload["data"])
    assert all(item["owned_by"] == "koality-gateway" for item in payload["data"])

    async with run_gateway(empty_config) as gw:
        async with httpx2.AsyncClient(base_url=gw.base_url, timeout=5.0) as client:
            empty = await client.get("/v1/models")
    empty_payload = empty.json()
    assert empty_payload == {
        "object": "list",
        "data": [],
        "first_id": None,
        "last_id": None,
        "has_more": False,
    }


async def test_models_passthrough_is_unmodified_and_sanitizes_headers(
    monkeypatch,
) -> None:
    mock = MockUpstream()
    raw_body = b'{"object":"list",  "data":[], "has_more": false}'
    mock.queue_models(
        {
            "status": 200,
            "body": raw_body,
            "content_type": "application/json",
            "headers": [
                ("connection", "x-hop-response"),
                ("x-hop-response", "drop"),
                ("x-visible", "yes"),
                ("set-cookie", "session=one; Path=/"),
                ("set-cookie", "theme=dark; HttpOnly"),
            ],
        }
    )
    monkeypatch.setenv("MOCK_UPSTREAM_KEY", "upstream-secret-value")
    async with run_upstream(mock) as upstream_url:
        config = make_config(
            [
                route(
                    "openai",
                    "openai/",
                    [target(f"{upstream_url}/v1", api_key_env="MOCK_UPSTREAM_KEY")],
                )
            ],
            models={"mode": "passthrough", "route": "openai"},
        )
        async with run_gateway(config) as gw:
            async with httpx2.AsyncClient(base_url=gw.base_url, timeout=5.0) as client:
                response = await client.get(
                    "/v1/models?limit=1&after=abc",
                    headers={
                        "authorization": "Bearer client-secret",
                        "x-api-key": "client-key",
                        "connection": "x-request-hop",
                        "x-request-hop": "drop",
                        "x-keep": "yes",
                    },
                )
    assert response.status_code == 200
    assert response.content == raw_body
    assert response.headers["content-type"] == "application/json"
    assert response.headers["x-visible"] == "yes"
    assert response.headers.get_list("set-cookie") == [
        "session=one; Path=/",
        "theme=dark; HttpOnly",
    ]
    assert "x-hop-response" not in response.headers
    assert len(mock.models_calls) == 1
    call = mock.models_calls[0]
    assert call.path == "/v1/models"
    assert call.query == "limit=1&after=abc"
    assert call.header_values("authorization") == ["Bearer upstream-secret-value"]
    assert call.header_values("x-api-key") == []
    assert call.header_values("x-request-hop") == []
    assert call.header_values("x-keep") == ["yes"]


async def test_models_passthrough_upstream_failure_returns_502_json() -> None:
    config = make_config(
        [
            route(
                "openai",
                "openai/",
                [target("http://127.0.0.1:1/v1")],
            )
        ],
        models={"mode": "passthrough", "route": "openai"},
    )
    async with run_gateway(config) as gw:
        async with httpx2.AsyncClient(base_url=gw.base_url, timeout=5.0) as client:
            response = await client.get("/v1/models")
    assert response.status_code == 502
    payload = orjson.loads(response.content)
    assert payload["error"]["code"] == "upstream_unavailable"


async def test_upstream_query_string_is_forwarded() -> None:
    mock = MockUpstream()
    async with run_upstream(mock) as upstream_url:
        config = make_config([route("openai", "openai/", [target(f"{upstream_url}/v1")])])
        async with run_gateway(config) as gw:
            async with httpx2.AsyncClient(base_url=gw.base_url, timeout=5.0) as client:
                response = await client.post(
                    "/v1/chat/completions?trace=1",
                    json={"model": "openai/mock-chat", "stream": True, "messages": []},
                )
        assert response.status_code == 200
        assert mock.chat_calls[0].query == "trace=1"
        assert mock.chat_calls[0].path == "/v1/chat/completions"
        assert response.content == b"".join(mock.default_chat["chunks"])
        assert response.content.endswith(b"data: [DONE]\n\n")
