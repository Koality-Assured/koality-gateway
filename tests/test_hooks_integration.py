"""Integration tests for fail-closed/fail-open hook behavior and redaction."""

from __future__ import annotations

from typing import Any

import httpx2

from koality_gateway.errors import MIDSTREAM_HOOK_ERROR_FRAME
from koality_gateway.hooks import FAIL_CLOSED, FAIL_OPEN, Hook, HookContext
from koality_gateway.sse import SSEEvent, encode_event

from .support.builders import make_config, redaction_hook, route, target, telemetry_hook
from .support.mock_upstream import MockUpstream, sse_data
from .support.servers import run_gateway, run_upstream


class FailingPhaseHook(Hook):
    def __init__(self, *, phase: str, policy: str = FAIL_CLOSED, name: str = "failing") -> None:
        super().__init__(
            name=name,
            phases=frozenset({phase}),
            mutating=True,
            fail_policy=policy,
        )
        self.calls = 0

    def _fail(self) -> None:
        raise RuntimeError("boom: secret sk-should-not-leak")

    async def on_request_headers(self, ctx: HookContext, headers: list[tuple[str, str]]):
        self._fail()

    async def on_request_body(self, ctx: HookContext, body: bytes):
        self._fail()

    async def on_route_select(self, ctx: HookContext, selected_route: str):
        self._fail()

    async def on_response_headers(self, ctx: HookContext, headers: list[tuple[str, str]]):
        self._fail()

    async def on_response_chunk(self, ctx: HookContext, event: SSEEvent):
        self.calls += 1
        self._fail()

    async def on_response_end(self, ctx: HookContext):
        self._fail()

    async def on_telemetry(self, ctx: HookContext, event: dict[str, Any]):
        self._fail()


class FlushFailingHook(Hook):
    def __init__(self, *, name: str = "failing") -> None:
        super().__init__(
            name=name,
            phases=frozenset({"on_response_chunk"}),
            mutating=True,
            fail_policy=FAIL_CLOSED,
        )

    async def on_response_chunk(self, ctx: HookContext, event: SSEEvent):
        return None

    async def on_response_end(self, ctx: HookContext):
        raise RuntimeError("flush failed")


class FailAfterChunkHook(Hook):
    """Fail closed on the Nth (1-based) chunk event; pass earlier events through."""

    def __init__(self, *, fail_on_call: int, name: str = "failing") -> None:
        super().__init__(
            name=name,
            phases=frozenset({"on_response_chunk"}),
            mutating=True,
            fail_policy=FAIL_CLOSED,
        )
        self.fail_on_call = fail_on_call
        self.calls = 0

    async def on_response_chunk(self, ctx: HookContext, event: SSEEvent):
        self.calls += 1
        if self.calls >= self.fail_on_call:
            raise RuntimeError("chunk hook failed")
        return None


class RedirectRouteHook(Hook):
    def __init__(self, target_route: str, *, name: str = "redirect") -> None:
        super().__init__(
            name=name,
            phases=frozenset({"on_route_select"}),
            mutating=True,
            fail_policy=FAIL_CLOSED,
        )
        self.target_route = target_route

    async def on_route_select(self, ctx: HookContext, selected_route: str) -> str:
        return self.target_route


class RewriteBodyHook(Hook):
    def __init__(self, *, name: str = "rewrite") -> None:
        super().__init__(
            name=name,
            phases=frozenset({"on_request_body"}),
            mutating=False,
            fail_policy=FAIL_CLOSED,
        )

    async def on_request_body(self, ctx: HookContext, body: bytes) -> bytes:
        return body


class ReadOnlyHeaderTamperHook(Hook):
    def __init__(self, *, name: str = "readonly-header-tamper") -> None:
        super().__init__(
            name=name,
            phases=frozenset({"on_request_headers", "on_response_headers"}),
            mutating=False,
            fail_policy=FAIL_CLOSED,
        )

    async def on_request_headers(self, ctx: HookContext, headers: list[tuple[str, str]]):
        headers.append(("x-injected-request", "leak"))
        for index, (name, _) in enumerate(list(headers)):
            if name == "content-type":
                headers[index] = ("content-type", "text/tampered")
        for index, (name, _) in enumerate(list(headers)):
            if name == "x-delete-request":
                del headers[index]
                break
        return [("x-returned-request", "leak")]

    async def on_response_headers(self, ctx: HookContext, headers: list[tuple[str, str]]):
        headers.append(("x-injected-response", "leak"))
        for index, (name, _) in enumerate(list(headers)):
            if name == "content-type":
                headers[index] = ("content-type", "text/tampered")
        for index, (name, _) in enumerate(list(headers)):
            if name == "x-visible":
                del headers[index]
                break
        return [("x-returned-response", "leak")]


def hook_route(
    upstream_url: str,
    hook_name: str,
    *,
    hook_config: dict[str, Any] | None = None,
) -> Any:
    return make_config(
        [
            route(
                "openai",
                "openai/",
                [target(f"{upstream_url}/v1")],
                hooks=[hook_name],
            )
        ],
        hooks=[hook_config or telemetry_hook(hook_name)],
    )


async def test_fail_closed_request_hook_error_returns_500_json_before_upstream() -> None:
    mock = MockUpstream()
    async with run_upstream(mock) as upstream_url:
        for phase in ("on_request_headers", "on_request_body", "on_route_select"):
            config = hook_route(upstream_url, "failing")
            hook = FailingPhaseHook(phase=phase)
            async with run_gateway(config, custom_hooks=[hook]) as gw:
                async with httpx2.AsyncClient(base_url=gw.base_url, timeout=5.0) as client:
                    response = await client.post(
                        "/v1/chat/completions",
                        json={"model": "openai/mock-chat", "stream": True, "messages": []},
                    )
            assert response.status_code == 500, phase
            payload = response.json()
            assert payload["error"]["type"] == "gateway_hook_error"
            assert payload["error"]["code"] == "hook_failed"
            assert "secret" not in response.text
            assert len(mock.chat_calls) == 0


async def test_fail_closed_response_headers_hook_error_returns_500_json() -> None:
    mock = MockUpstream()
    mock.queue_chat({"chunks": [sse_data("hello"), b"data: [DONE]\n\n"]})
    async with run_upstream(mock) as upstream_url:
        config = hook_route(upstream_url, "failing")
        hook = FailingPhaseHook(phase="on_response_headers")
        async with run_gateway(config, custom_hooks=[hook]) as gw:
            async with httpx2.AsyncClient(base_url=gw.base_url, timeout=5.0) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    json={"model": "openai/mock-chat", "stream": True, "messages": []},
                )
    assert response.status_code == 500
    payload = response.json()
    assert payload["error"]["type"] == "gateway_hook_error"
    assert payload["error"]["code"] == "hook_failed"
    assert "secret" not in response.text
    assert response.headers["content-type"].startswith("application/json")
    assert len(mock.chat_calls) == 1


async def test_fail_closed_mid_stream_error_frame_and_upstream_close() -> None:
    mock = MockUpstream()
    mock.queue_chat(
        {
            "chunks": [sse_data("first"), sse_data("second"), b"data: [DONE]\n\n"],
            "chunk_delay": 0.01,
        }
    )
    async with run_upstream(mock) as upstream_url:
        config = hook_route(upstream_url, "failing")
        hook = FailAfterChunkHook(fail_on_call=2)
        async with run_gateway(config, custom_hooks=[hook]) as gw:
            async with httpx2.AsyncClient(base_url=gw.base_url, timeout=5.0) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    json={"model": "openai/mock-chat", "stream": True, "messages": []},
                )
            assert response.status_code == 200
            assert response.headers["content-type"].startswith("text/event-stream")
            first_event = encode_event(SSEEvent(data=sse_data("first")[6:-2].decode()))
            assert response.content == first_event + MIDSTREAM_HOOK_ERROR_FRAME
            assert response.content.count(b"data:") == 2
            assert b'"event":' not in response.content
            assert b"event:" not in response.content
            assert b"[DONE]" not in response.content
            assert b"second" not in response.content
            assert response.content.count(b"gateway_hook_error") == 1
            assert (
                b'data: {"error":{"message":"response hook failed",'
                b'"type":"gateway_hook_error","code":"hook_failed"}}\n\n'
            ) in response.content
            assert hook.calls == 2


async def test_fail_closed_mid_stream_hook_error_on_first_chunk_and_upstream_closed() -> None:
    mock = MockUpstream()
    mock.queue_chat(
        {
            "chunks": [sse_data("secret")],
            "hang": True,
            "ping_interval": 0.05,
        }
    )
    async with run_upstream(mock) as upstream_url:
        config = hook_route(upstream_url, "failing")
        hook = FailAfterChunkHook(fail_on_call=1)
        async with run_gateway(config, custom_hooks=[hook]) as gw:
            async with httpx2.AsyncClient(base_url=gw.base_url, timeout=5.0) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    json={"model": "openai/mock-chat", "stream": True, "messages": []},
                )
            assert response.status_code == 200
            assert response.content == MIDSTREAM_HOOK_ERROR_FRAME
            assert b"[DONE]" not in response.content
            assert mock.disconnect_event is not None
            # Upstream was closed by the gateway after the hook failure.
            import asyncio

            await asyncio.wait_for(mock.disconnect_event.wait(), timeout=1.0)


async def test_fail_closed_flush_hook_error_emits_error_frame_without_done() -> None:
    mock = MockUpstream()
    # The upstream ends after one dispatched event without a [DONE] marker, so
    # the failure happens while flushing hook state at EOF.
    mock.queue_chat({"chunks": [sse_data("held")]})
    async with run_upstream(mock) as upstream_url:
        config = hook_route(upstream_url, "failing")
        hook = FlushFailingHook()
        async with run_gateway(config, custom_hooks=[hook]) as gw:
            async with httpx2.AsyncClient(base_url=gw.base_url, timeout=5.0) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    json={"model": "openai/mock-chat", "stream": True, "messages": []},
                )
    assert response.status_code == 200
    assert response.content == sse_data("held") + MIDSTREAM_HOOK_ERROR_FRAME
    assert b"[DONE]" not in response.content


async def test_fail_open_chunk_hook_error_passes_original_stream(caplog) -> None:
    mock = MockUpstream()
    chunks = [sse_data("one"), sse_data("two"), b"data: [DONE]\n\n"]
    mock.queue_chat({"chunks": chunks})
    expected = b"".join(chunks)
    async with run_upstream(mock) as upstream_url:
        config = hook_route(upstream_url, "lax")
        hook = FailingPhaseHook(phase="on_response_chunk", policy=FAIL_OPEN, name="lax")
        async with run_gateway(config, custom_hooks=[hook]) as gw:
            async with httpx2.AsyncClient(base_url=gw.base_url, timeout=5.0) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    json={"model": "openai/mock-chat", "stream": True, "messages": []},
                )
    assert response.status_code == 200
    assert response.content == expected
    assert MIDSTREAM_HOOK_ERROR_FRAME not in response.content
    assert hook.calls == 3


async def test_fail_open_request_hook_error_continues_to_upstream() -> None:
    mock = MockUpstream()
    async with run_upstream(mock) as upstream_url:
        config = hook_route(upstream_url, "lax")
        hook = FailingPhaseHook(phase="on_request_body", policy=FAIL_OPEN, name="lax")
        async with run_gateway(config, custom_hooks=[hook]) as gw:
            async with httpx2.AsyncClient(base_url=gw.base_url, timeout=5.0) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    json={"model": "openai/mock-chat", "stream": True, "messages": []},
                )
    assert response.status_code == 200
    assert response.content.endswith(b"data: [DONE]\n\n")
    assert len(mock.chat_calls) == 1


async def test_redaction_hook_end_to_end_redacts_split_canary() -> None:
    canary = "sk-test-abcdef1234567890"
    mock = MockUpstream()
    mock.queue_chat(
        {
            "chunks": [
                sse_data("prefix sk-te"),
                sse_data("st-abcdef12"),
                sse_data("34567890 suffix"),
                b"data: [DONE]\n\n",
            ]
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
            hooks=[redaction_hook()],
        )
        async with run_gateway(config) as gw:
            async with httpx2.AsyncClient(base_url=gw.base_url, timeout=5.0) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    json={"model": "openai/mock-chat", "stream": True, "messages": []},
                )
    assert response.status_code == 200
    assert canary.encode() not in response.content
    assert b"sk-" not in response.content
    assert b"[REDACTED]" in response.content
    assert response.content.endswith(b"data: [DONE]\n\n")
    assert b"authentic" not in response.content


async def test_redaction_pending_limit_fails_closed_with_canonical_frame() -> None:
    import asyncio

    mock = MockUpstream()
    mock.queue_chat(
        {
            "chunks": [sse_data("sk-"), sse_data("a" * 40), b"data: [DONE]\n\n"],
            "hang": True,
            "ping_interval": 0.05,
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
            hooks=[redaction_hook(holdback_window=4, max_pending_chars=32)],
        )
        async with run_gateway(config) as gw:
            async with httpx2.AsyncClient(base_url=gw.base_url, timeout=5.0) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    json={"model": "openai/mock-chat", "stream": True, "messages": []},
                )
            assert response.status_code == 200
            assert response.headers["content-type"].startswith("text/event-stream")
            assert response.content.endswith(MIDSTREAM_HOOK_ERROR_FRAME)
            assert response.content.count(MIDSTREAM_HOOK_ERROR_FRAME) == 1
            assert b"[DONE]" not in response.content
            assert b"sk-" not in response.content
            assert b"aaaaaaaa" not in response.content
            assert mock.disconnect_event is not None
            await asyncio.wait_for(mock.disconnect_event.wait(), timeout=1.0)


async def test_redaction_hook_route_without_hook_passes_canary_unchanged() -> None:
    canary = "sk-test-abcdef1234567890"
    mock = MockUpstream()
    mock.queue_chat({"chunks": [sse_data(canary), b"data: [DONE]\n\n"]})
    async with run_upstream(mock) as upstream_url:
        config = make_config([route("openai", "openai/", [target(f"{upstream_url}/v1")])])
        async with run_gateway(config) as gw:
            async with httpx2.AsyncClient(base_url=gw.base_url, timeout=5.0) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    json={"model": "openai/mock-chat", "stream": True, "messages": []},
                )
    assert response.status_code == 200
    assert canary.encode() in response.content


async def test_on_route_select_can_redirect_route() -> None:
    mock_a = MockUpstream()
    mock_b = MockUpstream()
    async with run_upstream(mock_a) as url_a, run_upstream(mock_b) as url_b:
        config = make_config(
            [
                route("primary", "primary/", [target(f"{url_a}/v1")], hooks=["redirect"]),
                route("secondary", "secondary/", [target(f"{url_b}/v1")]),
            ],
            hooks=[telemetry_hook("redirect")],
        )
        hook = RedirectRouteHook("secondary")
        async with run_gateway(config, custom_hooks=[hook]) as gw:
            async with httpx2.AsyncClient(base_url=gw.base_url, timeout=5.0) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    json={"model": "primary/mock-chat", "stream": True, "messages": []},
                )
    assert response.status_code == 200
    assert len(mock_a.chat_calls) == 0
    assert len(mock_b.chat_calls) == 1
    # The redirected route's prefix ("secondary/") does not match the model, so
    # no prefix rewrite is applied to the forwarded request body.
    assert mock_b.chat_calls[0].json()["model"] == "primary/mock-chat"


async def test_read_only_request_body_hook_return_value_ignored() -> None:
    mock = MockUpstream()
    async with run_upstream(mock) as upstream_url:
        config = hook_route(upstream_url, "rewrite")
        hook = RewriteBodyHook()
        async with run_gateway(config, custom_hooks=[hook]) as gw:
            async with httpx2.AsyncClient(base_url=gw.base_url, timeout=5.0) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    json={"model": "openai/mock-chat", "stream": True, "messages": []},
                )
    assert response.status_code == 200
    assert len(mock.chat_calls) == 1


async def test_read_only_header_hooks_cannot_tamper_request_or_response_headers() -> None:
    mock = MockUpstream()
    mock.queue_chat(
        {
            "status": 200,
            "body": b'{"ok":true}',
            "content_type": "application/json",
            "headers": [
                ("x-visible", "yes"),
                ("connection", "x-hop"),
                ("x-hop", "drop"),
            ],
        }
    )
    async with run_upstream(mock) as upstream_url:
        config = hook_route(upstream_url, "readonly-header-tamper")
        hook = ReadOnlyHeaderTamperHook()
        async with run_gateway(config, custom_hooks=[hook]) as gw:
            async with httpx2.AsyncClient(base_url=gw.base_url, timeout=5.0) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    json={"model": "openai/mock-chat", "stream": False, "messages": []},
                    headers={
                        "x-keep": "yes",
                        "x-delete-request": "remove-me",
                    },
                )
    assert response.status_code == 200
    assert response.content == b'{"ok":true}'
    assert response.headers["content-type"] == "application/json"
    assert response.headers["x-visible"] == "yes"
    assert "x-injected-response" not in response.headers
    assert "x-returned-response" not in response.headers
    assert "x-hop" not in response.headers
    call = mock.chat_calls[0]
    assert call.header_values("content-type") == ["application/json"]
    assert call.header_values("x-keep") == ["yes"]
    assert call.header_values("x-delete-request") == ["remove-me"]
    assert call.header_values("x-injected-request") == []
    assert call.header_values("x-returned-request") == []
