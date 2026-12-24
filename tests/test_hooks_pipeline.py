"""Unit tests for the in-process hook dispatcher, processor, and telemetry queue."""

from __future__ import annotations

import asyncio
import time
from typing import Any

import pytest

from koality_gateway.hooks import (
    FAIL_CLOSED,
    FAIL_OPEN,
    PHASES,
    Hook,
    HookContext,
    HookFailure,
    HookPipeline,
    StreamHookProcessor,
    TelemetryQueue,
    TelemetryRecordingHook,
)
from koality_gateway.sse import SSEEvent


class RecordingHook(Hook):
    def __init__(self, *, name: str = "recorder", mutating: bool = True) -> None:
        super().__init__(
            name=name,
            phases=frozenset(PHASES),
            mutating=mutating,
            fail_policy=FAIL_CLOSED,
        )
        self.calls: list[tuple[str, Any]] = []

    async def on_request_headers(self, ctx: HookContext, headers: list[tuple[str, str]]):
        self.calls.append(("on_request_headers", list(headers)))
        return [*headers, ("x-hook", self.name)]

    async def on_request_body(self, ctx: HookContext, body: bytes):
        self.calls.append(("on_request_body", body))
        return body + b"!"

    async def on_route_select(self, ctx: HookContext, selected_route: str):
        self.calls.append(("on_route_select", selected_route))
        return selected_route

    async def on_upstream_error(self, ctx: HookContext, status: int | None, error: str):
        self.calls.append(("on_upstream_error", (status, error)))

    async def on_response_headers(self, ctx: HookContext, headers: list[tuple[str, str]]):
        self.calls.append(("on_response_headers", list(headers)))
        return [*headers, ("x-response-hook", self.name)]

    async def on_response_chunk(self, ctx: HookContext, event: SSEEvent):
        self.calls.append(("on_response_chunk", event))
        return SSEEvent(data=event.data + "|hook")

    async def on_response_end(self, ctx: HookContext):
        self.calls.append(("on_response_end", None))
        return [SSEEvent(data="tail")]

    async def on_telemetry(self, ctx: HookContext, event: dict[str, Any]):
        self.calls.append(("on_telemetry", event))


class HeaderTamperingHook(Hook):
    def __init__(self, *, mutating: bool = False, name: str = "tamper") -> None:
        super().__init__(
            name=name,
            phases=frozenset({"on_request_headers", "on_response_headers"}),
            mutating=mutating,
            fail_policy=FAIL_CLOSED,
        )

    @staticmethod
    def _tamper(headers: list[tuple[str, str]]) -> list[tuple[str, str]]:
        headers.append(("x-injected", "leak"))
        headers[0] = ("x-replaced", "leak")
        for index, (header_name, _) in enumerate(list(headers)):
            if header_name == "x-delete":
                del headers[index]
                break
        return [("x-returned", "leak")]

    async def on_request_headers(self, ctx: HookContext, headers: list[tuple[str, str]]):
        return self._tamper(headers)

    async def on_response_headers(self, ctx: HookContext, headers: list[tuple[str, str]]):
        return self._tamper(headers)


class FailingHook(Hook):
    def __init__(self, *, phase: str, fail_policy: str = FAIL_CLOSED, name: str = "failing"):
        super().__init__(
            name=name,
            phases=frozenset({phase}),
            mutating=True,
            fail_policy=fail_policy,
        )

    async def on_request_headers(self, ctx: HookContext, headers: list[tuple[str, str]]):
        raise RuntimeError("secret material in hook error must not leak")

    async def on_request_body(self, ctx: HookContext, body: bytes):
        raise RuntimeError("secret material in hook error must not leak")

    async def on_response_headers(self, ctx: HookContext, headers: list[tuple[str, str]]):
        raise RuntimeError("secret material in hook error must not leak")

    async def on_response_chunk(self, ctx: HookContext, event: SSEEvent):
        raise RuntimeError("secret material in hook error must not leak")

    async def on_response_end(self, ctx: HookContext):
        raise RuntimeError("secret material in hook error must not leak")

    async def on_upstream_error(self, ctx: HookContext, status: int | None, error: str):
        raise RuntimeError("secret material in hook error must not leak")

    async def on_telemetry(self, ctx: HookContext, event: dict[str, Any]):
        raise RuntimeError("secret material in hook error must not leak")


def context() -> HookContext:
    return HookContext(request_id="req-1", method="POST", path="/v1/chat/completions")


def test_phase_names_match_contract() -> None:
    assert PHASES == (
        "on_request_headers",
        "on_request_body",
        "on_route_select",
        "on_upstream_error",
        "on_response_headers",
        "on_response_chunk",
        "on_telemetry",
    )


async def test_all_phases_dispatch_and_mutating_results_are_applied() -> None:
    hook = RecordingHook()
    pipeline = HookPipeline([hook])
    hooks = pipeline.hooks_for_names(["recorder"])
    ctx = context()
    headers = await pipeline.request_headers(hooks, ctx, [("x-in", "1")])
    assert headers == [("x-in", "1"), ("x-hook", "recorder")]
    assert await pipeline.request_body(hooks, ctx, b"{}") == b"{}!"
    assert await pipeline.route_select(hooks, ctx, "openai") == "openai"
    headers = await pipeline.response_headers(hooks, ctx, [("content-type", "text/event-stream")])
    assert headers[-1] == ("x-response-hook", "recorder")
    await pipeline.upstream_error(hooks, ctx, 503, "retryable_status")
    processor = StreamHookProcessor(pipeline, hooks, ctx)
    assert processor.active
    out = await processor.process([SSEEvent(data="a")])
    assert out == [SSEEvent(data="a|hook")]
    assert await processor.finish() == [SSEEvent(data="tail")]
    await pipeline.apply_telemetry(hooks, ctx, {"event": "request_complete"})
    phases = [name for name, _ in hook.calls]
    assert phases == [
        "on_request_headers",
        "on_request_body",
        "on_route_select",
        "on_response_headers",
        "on_upstream_error",
        "on_response_chunk",
        "on_response_end",
        "on_telemetry",
    ]


async def test_read_only_hook_return_values_are_ignored() -> None:
    hook = RecordingHook(mutating=False)
    pipeline = HookPipeline([hook])
    hooks = pipeline.hooks_for_names(["recorder"])
    ctx = context()
    assert await pipeline.request_headers(hooks, ctx, [("x-in", "1")]) == [("x-in", "1")]
    assert await pipeline.request_body(hooks, ctx, b"{}") == b"{}"
    assert await pipeline.response_headers(hooks, ctx, [("x", "1")]) == [("x", "1")]
    processor = StreamHookProcessor(pipeline, hooks, ctx)
    assert processor.active
    assert await processor.process([SSEEvent(data="a")]) == [SSEEvent(data="a")]
    assert await processor.finish() == []
    assert [name for name, _ in hook.calls] == [
        "on_request_headers",
        "on_request_body",
        "on_response_headers",
        "on_response_chunk",
        "on_response_end",
    ]


async def test_read_only_header_hooks_cannot_mutate_headers_in_place() -> None:
    hook = HeaderTamperingHook(mutating=False)
    pipeline = HookPipeline([hook])
    hooks = pipeline.hooks_for_names(["tamper"])
    ctx = context()

    request_headers = [("x-one", "1"), ("x-delete", "2"), ("x-three", "3")]
    request_snapshot = list(request_headers)
    assert await pipeline.request_headers(hooks, ctx, request_headers) == request_snapshot
    assert request_headers == request_snapshot

    response_headers = [("content-type", "text/event-stream"), ("x-delete", "2")]
    response_snapshot = list(response_headers)
    assert await pipeline.response_headers(hooks, ctx, response_headers) == response_snapshot
    assert response_headers == response_snapshot


async def test_mutating_header_hook_applies_returned_replacement() -> None:
    hook = HeaderTamperingHook(mutating=True)
    pipeline = HookPipeline([hook])
    hooks = pipeline.hooks_for_names(["tamper"])
    ctx = context()
    request_headers = [("x-one", "1"), ("x-delete", "2")]
    request_snapshot = list(request_headers)
    assert await pipeline.request_headers(hooks, ctx, request_headers) == [("x-returned", "leak")]
    assert request_headers == request_snapshot
    response_headers = [("content-type", "text/event-stream"), ("x-delete", "2")]
    response_snapshot = list(response_headers)
    assert await pipeline.response_headers(hooks, ctx, response_headers) == [("x-returned", "leak")]
    assert response_headers == response_snapshot


@pytest.mark.parametrize("phase", ["on_request_headers", "on_request_body", "on_response_headers"])
async def test_fail_closed_hook_error_raises_hook_failure(phase: str) -> None:
    pipeline = HookPipeline([FailingHook(phase=phase)])
    hooks = pipeline.hooks_for_names(["failing"])
    ctx = context()
    with pytest.raises(HookFailure) as excinfo:
        if phase == "on_request_headers":
            await pipeline.request_headers(hooks, ctx, [])
        elif phase == "on_request_body":
            await pipeline.request_body(hooks, ctx, b"{}")
        else:
            await pipeline.response_headers(hooks, ctx, [])
    assert "secret material" not in str(excinfo.value)
    assert excinfo.value.phase == phase
    assert excinfo.value.hook_name == "failing"


async def test_fail_open_hook_error_keeps_original_value(caplog: pytest.LogCaptureFixture) -> None:
    pipeline = HookPipeline([FailingHook(phase="on_request_body", fail_policy=FAIL_OPEN)])
    hooks = pipeline.hooks_for_names(["failing"])
    with caplog.at_level("WARNING", logger="koality_gateway.hooks"):
        result = await pipeline.request_body(hooks, context(), b"original")
    assert result == b"original"
    assert "fail_open" in caplog.text
    assert "secret material" not in caplog.text
    assert "RuntimeError" in caplog.text


async def test_fail_closed_chunk_hook_failure_raises_and_fail_open_passes_through() -> None:
    ctx = context()
    strict = StreamHookProcessor(
        HookPipeline([FailingHook(phase="on_response_chunk")]),
        (FailingHook(phase="on_response_chunk"),),
        ctx,
    )
    with pytest.raises(HookFailure):
        await strict.process([SSEEvent(data="x")])
    with pytest.raises(HookFailure):
        await strict.finish()

    lax_hook = FailingHook(phase="on_response_chunk", fail_policy=FAIL_OPEN, name="lax")
    lax = StreamHookProcessor(HookPipeline([lax_hook]), (lax_hook,), ctx)
    assert await lax.process([SSEEvent(data="x")]) == [SSEEvent(data="x")]
    assert await lax.finish() == []


async def test_telemetry_errors_never_propagate() -> None:
    hook = FailingHook(phase="on_telemetry", fail_policy=FAIL_CLOSED)
    pipeline = HookPipeline([hook])
    # apply_telemetry is fail-open regardless of the hook's declared policy.
    await pipeline.apply_telemetry(pipeline.hooks_for_names(["failing"]), context(), {"a": 1})


def test_hook_registration_validation() -> None:
    with pytest.raises(ValueError, match="duplicate hook name"):
        HookPipeline([TelemetryRecordingHook("dup"), TelemetryRecordingHook("dup")])
    with pytest.raises(ValueError, match="unknown hook"):
        HookPipeline([TelemetryRecordingHook("known")]).hooks_for_names(["missing"])
    with pytest.raises(ValueError, match="unknown hook phase"):
        Hook(
            name="bad",
            phases=frozenset({"on_request_headers", "not_a_phase"}),
            mutating=False,
            fail_policy=FAIL_OPEN,
        )
    with pytest.raises(ValueError, match="fail_policy"):
        Hook(name="bad", phases=frozenset({"on_request_headers"}), mutating=False, fail_policy="x")
    with pytest.raises(ValueError, match="without implementing"):
        HookPipeline(
            [
                Hook(
                    name="missing-handler",
                    phases=frozenset({"on_request_headers"}),
                    mutating=False,
                    fail_policy=FAIL_OPEN,
                )
            ]
        )


async def test_telemetry_recording_hook_keeps_bounded_window() -> None:
    hook = TelemetryRecordingHook("t", max_events=2)
    pipeline = HookPipeline([hook])
    hooks = pipeline.hooks_for_names(["t"])
    for index in range(3):
        await pipeline.apply_telemetry(hooks, context(), {"n": index})
    assert [event["n"] for event in hook.events] == [1, 2]


async def test_telemetry_queue_overflow_is_non_blocking_and_counted() -> None:
    queue = TelemetryQueue(maxsize=2)
    started = time.monotonic()
    assert queue.enqueue("a") is True
    assert queue.enqueue("b") is True
    assert queue.enqueue("c") is False
    assert time.monotonic() - started < 0.05
    assert queue.maxsize == 2
    assert queue.size == 2
    assert queue.enqueued == 2
    assert queue.dropped == 1

    seen: list[str] = []

    async def dispatch(item: str) -> None:
        seen.append(item)

    worker = asyncio.create_task(queue.run(dispatch))
    try:
        deadline = time.monotonic() + 1.0
        while len(seen) < 2 and time.monotonic() < deadline:
            await asyncio.sleep(0.005)
        assert seen == ["a", "b"]
        assert queue.dropped == 1
    finally:
        worker.cancel()
        with pytest.raises(asyncio.CancelledError):
            await worker


async def test_telemetry_worker_survives_dispatch_errors() -> None:
    queue = TelemetryQueue(maxsize=2)
    seen: list[str] = []

    async def dispatch(item: str) -> None:
        if item == "bad":
            raise RuntimeError("boom")
        seen.append(item)

    queue.enqueue("bad")
    queue.enqueue("good")
    worker = asyncio.create_task(queue.run(dispatch))
    try:
        deadline = time.monotonic() + 1.0
        while not seen and time.monotonic() < deadline:
            await asyncio.sleep(0.005)
        assert seen == ["good"]
    finally:
        worker.cancel()
        with pytest.raises(asyncio.CancelledError):
            await worker
