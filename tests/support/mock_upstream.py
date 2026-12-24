"""Configurable in-process ASGI mock upstream used by integration tests."""

from __future__ import annotations

import asyncio
import time
from collections import deque
from contextlib import suppress
from dataclasses import dataclass
from typing import Any

import orjson


@dataclass
class RecordedRequest:
    method: str
    path: str
    query: str
    headers: list[tuple[str, str]]
    body: bytes

    def json(self) -> Any:
        return orjson.loads(self.body) if self.body else None

    def header_values(self, name: str) -> list[str]:
        target = name.lower()
        return [value for key, value in self.headers if key.lower() == target]


def sse_data(content: str, *, index: int = 0) -> bytes:
    chunk = {
        "id": "chatcmpl-mock",
        "object": "chat.completion.chunk",
        "created": 1700000000,
        "model": "mock-chat",
        "choices": [{"index": index, "delta": {"content": content}, "finish_reason": None}],
    }
    return b"data: " + orjson.dumps(chunk) + b"\n\n"


class MockUpstream:
    """Small ASGI app whose chat behavior is selected per call."""

    def __init__(self) -> None:
        self.chat_calls: list[RecordedRequest] = []
        self.models_calls: list[RecordedRequest] = []
        self.chat_behaviors: deque[dict[str, Any]] = deque()
        self.default_chat: dict[str, Any] = {
            "chunks": [
                sse_data("hello"),
                b"data: [DONE]\n\n",
            ]
        }
        self.models_behavior: dict[str, Any] = {
            "status": 200,
            "json": {
                "object": "list",
                "data": [
                    {
                        "id": "mock-model",
                        "object": "model",
                        "created": 1700000000,
                        "owned_by": "mock",
                    }
                ],
                "first_id": "mock-model",
                "last_id": "mock-model",
                "has_more": False,
            },
        }
        self.disconnect_event: asyncio.Event | None = None
        self.disconnected_at: float | None = None
        self.stream_errors: list[BaseException] = []

    def queue_chat(self, behavior: dict[str, Any]) -> None:
        self.chat_behaviors.append(behavior)

    def queue_models(self, behavior: dict[str, Any]) -> None:
        self.models_behavior = behavior

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] == "lifespan":
            while True:
                message = await receive()
                if message["type"] == "lifespan.startup":
                    await send({"type": "lifespan.startup.complete"})
                elif message["type"] == "lifespan.shutdown":
                    await send({"type": "lifespan.shutdown.complete"})
                    return
        if scope["type"] != "http":
            return
        body = bytearray()
        while True:
            message = await receive()
            if message["type"] == "http.request":
                body += message.get("body", b"")
                if not message.get("more_body", False):
                    break
            elif message["type"] == "http.disconnect":
                return
        headers = [
            (key.decode("latin-1").lower(), value.decode("latin-1"))
            for key, value in scope.get("headers", [])
        ]
        recorded = RecordedRequest(
            method=scope["method"],
            path=scope["path"],
            query=scope.get("query_string", b"").decode("latin-1"),
            headers=headers,
            body=bytes(body),
        )
        path = scope["path"]
        if path.endswith("/chat/completions"):
            self.chat_calls.append(recorded)
            behavior = self.chat_behaviors.popleft() if self.chat_behaviors else self.default_chat
            await self._chat(behavior, receive, send)
        elif path.endswith("/models"):
            self.models_calls.append(recorded)
            await self._simple(self.models_behavior, send)
        else:
            await self._simple({"status": 404, "json": {"error": "not found"}}, send)

    async def _simple(self, behavior: dict[str, Any], send: Any) -> None:
        status = behavior.get("status", 200)
        body = behavior.get("body")
        if body is None:
            body = orjson.dumps(behavior.get("json", {}))
        elif isinstance(body, str):
            body = body.encode("utf-8")
        content_type = behavior.get("content_type", "application/json")
        extra = [(k.lower(), v) for k, v in behavior.get("headers", [])]
        headers: list[tuple[bytes, bytes]] = [(b"content-type", content_type.encode())]
        headers.extend((k.encode("latin-1"), v.encode("latin-1")) for k, v in extra)
        if not any(k == "content-length" for k, _ in extra):
            headers.append((b"content-length", str(len(body)).encode()))
        await send({"type": "http.response.start", "status": status, "headers": headers})
        await send({"type": "http.response.body", "body": body, "more_body": False})

    async def _chat(self, behavior: dict[str, Any], receive: Any, send: Any) -> None:
        if "chunks" not in behavior and "body" not in behavior:
            await self._simple(behavior, send)
            return
        delay_before_headers = float(behavior.get("delay_before_headers", 0.0))
        if delay_before_headers:
            await asyncio.sleep(delay_before_headers)
        status = behavior.get("status", 200)
        content_type = behavior.get("content_type", "text/event-stream")
        extra = [(k.lower(), v) for k, v in behavior.get("headers", [])]
        headers: list[tuple[bytes, bytes]] = [(b"content-type", content_type.encode())]
        headers.extend((k.encode("latin-1"), v.encode("latin-1")) for k, v in extra)
        if "body" in behavior and "chunks" not in behavior:
            body = behavior["body"]
            if isinstance(body, str):
                body = body.encode("utf-8")
            await send({"type": "http.response.start", "status": status, "headers": headers})
            await send({"type": "http.response.body", "body": body, "more_body": False})
            return
        chunks = list(behavior.get("chunks", []))
        chunk_delay = float(behavior.get("chunk_delay", 0.0))
        abort_after = behavior.get("abort_after")
        hang = bool(behavior.get("hang", False))
        await send({"type": "http.response.start", "status": status, "headers": headers})
        try:
            for index, chunk in enumerate(chunks):
                await send({"type": "http.response.body", "body": chunk, "more_body": True})
                if abort_after is not None and index + 1 >= abort_after:
                    raise RuntimeError("mock upstream aborted mid-stream")
                if chunk_delay:
                    await asyncio.sleep(chunk_delay)
            if hang:
                disconnect_event = asyncio.Event()
                self.disconnect_event = disconnect_event

                async def watch_disconnect() -> None:
                    while True:
                        message = await receive()
                        if message["type"] == "http.disconnect":
                            self.disconnected_at = time.monotonic()
                            disconnect_event.set()
                            return

                watcher = asyncio.create_task(watch_disconnect())
                try:
                    ping = behavior.get("ping", b": ping\n\n")
                    interval = float(behavior.get("ping_interval", 0.05))
                    while not disconnect_event.is_set():
                        await asyncio.sleep(interval)
                        if disconnect_event.is_set():
                            break
                        await send({"type": "http.response.body", "body": ping, "more_body": True})
                finally:
                    watcher.cancel()
                    with suppress(asyncio.CancelledError):
                        await watcher
            await send({"type": "http.response.body", "body": b"", "more_body": False})
            behavior["completed_at"] = time.monotonic()
        except asyncio.CancelledError:
            if self.disconnect_event is None:
                self.disconnect_event = asyncio.Event()
            self.disconnected_at = time.monotonic()
            self.disconnect_event.set()
            raise
        except Exception as exc:
            self.stream_errors.append(exc)
            raise
