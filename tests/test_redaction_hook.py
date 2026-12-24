"""Unit tests for the split-token secret redaction hook and holdback logic."""

from __future__ import annotations

from typing import Any

import orjson
import pytest

from koality_gateway.hooks import (
    HookContext,
    HookFailure,
    HookPipeline,
    SplitTokenRedactionHook,
    StreamHookProcessor,
)
from koality_gateway.sse import SSEEvent, SSEParser, encode_item

from .support.mock_upstream import sse_data

CANARY = "sk-test-abcdef1234567890"


def chunk_event(content: str, *, index: int = 0, **extra: Any) -> SSEEvent:
    payload: dict[str, Any] = {
        "id": "chatcmpl-mock",
        "object": "chat.completion.chunk",
        "created": 1700000000,
        "model": "mock-chat",
        "choices": [
            {
                "index": index,
                "delta": {"content": content},
                "finish_reason": None,
                **extra,
            }
        ],
    }
    return SSEEvent(data=orjson.dumps(payload).decode("utf-8"))


def contents_from_output(events: list[SSEEvent]) -> str:
    parts: list[str] = []
    for event in events:
        if event.data == "[DONE]":
            continue
        obj = orjson.loads(event.data)
        for choice in obj.get("choices", []):
            value = choice.get("delta", {}).get("content")
            if isinstance(value, str):
                parts.append(value)
    return "".join(parts)


async def run_processor(
    hook: SplitTokenRedactionHook,
    events: list[SSEEvent],
) -> tuple[list[SSEEvent], HookContext]:
    pipeline = HookPipeline([hook])
    hooks = pipeline.hooks_for_names([hook.name])
    ctx = HookContext(request_id="req-redact")
    processor = StreamHookProcessor(pipeline, hooks, ctx)
    output: list[SSEEvent] = []
    for event in events:
        output.extend(await processor.process([event]))
    output.extend(await processor.finish())
    return output, ctx


async def test_canary_split_across_three_deltas_is_fully_redacted() -> None:
    hook = SplitTokenRedactionHook()
    events = [
        chunk_event("prefix sk-te"),
        chunk_event("st-abcdef12"),
        chunk_event("34567890 suffix"),
        SSEEvent(data="[DONE]"),
    ]
    output, _ = await run_processor(hook, events)
    serialized = b"".join(encode_item(event) for event in output)
    assert CANARY.encode() not in serialized
    assert b"sk-test" not in serialized
    assert b"sk-" not in serialized
    assert contents_from_output(output) == "prefix [REDACTED] suffix"
    # [DONE] is preserved and the flush chunk precedes it.
    assert output[-1] == SSEEvent(data="[DONE]")
    assert contents_from_output([output[-2]]) == "prefix [REDACTED] suffix"
    # Held content was not leaked early: the first three deltas emitted nothing.
    assert all(
        orjson.loads(event.data)["choices"][0]["delta"]["content"] == "" for event in output[:-2]
    )


async def test_holdback_window_emits_safe_prefix_and_redacts_boundary_token() -> None:
    hook = SplitTokenRedactionHook(holdback_window=64)
    text = "A" * 70 + " " + CANARY + " " + "B" * 80
    pieces = [
        text[:40],
        text[40:80],
        text[80:130],
        text[130:],
    ]
    events = [chunk_event(piece) for piece in pieces] + [SSEEvent(data="[DONE]")]
    output, _ = await run_processor(hook, events)
    assert CANARY not in b"".join(encode_item(event) for event in output).decode()
    assert contents_from_output(output) == "A" * 70 + " [REDACTED] " + "B" * 80
    # At least one chunk was emitted before the final flush.
    assert len(output) > 2
    assert output[-1].data == "[DONE]"


async def test_long_token_crossing_release_boundary_is_held_until_it_ends() -> None:
    hook = SplitTokenRedactionHook(holdback_window=16)
    long_token = "sk-" + "a" * 40
    text = "x" * 30 + long_token + " tail"
    pieces = [text[index : index + 10] for index in range(0, len(text), 10)]
    events = [chunk_event(piece) for piece in pieces] + [SSEEvent(data="[DONE]")]
    output, _ = await run_processor(hook, events)
    rendered = b"".join(encode_item(event) for event in output).decode()
    assert long_token not in rendered
    assert contents_from_output(output) == "x" * 30 + "[REDACTED] tail"


async def test_eof_without_done_flushes_redacted_holdback() -> None:
    hook = SplitTokenRedactionHook()
    output, _ = await run_processor(hook, [chunk_event("tail " + CANARY)])
    assert output
    assert CANARY not in b"".join(encode_item(event) for event in output).decode()
    assert contents_from_output(output) == "tail [REDACTED]"
    assert all(event.data != "[DONE]" for event in output)


async def test_multiple_choice_indexes_have_independent_holdback() -> None:
    hook = SplitTokenRedactionHook()
    events = [
        chunk_event("a sk-te", index=0),
        chunk_event("b sk-test-", index=1),
        chunk_event("st-abcdef12", index=0),
        chunk_event("abcdef1234567890", index=1),
        chunk_event("34567890", index=0),
        SSEEvent(data="[DONE]"),
    ]
    output, _ = await run_processor(hook, events)
    per_index: dict[int, str] = {}
    for event in output:
        if event.data == "[DONE]":
            continue
        obj = orjson.loads(event.data)
        for choice in obj["choices"]:
            index = choice["index"]
            content = choice["delta"]["content"]
            per_index[index] = per_index.get(index, "") + content
    assert per_index == {0: "a [REDACTED]", 1: "b [REDACTED]"}


async def test_non_json_and_non_content_events_pass_through() -> None:
    hook = SplitTokenRedactionHook()
    finish_event = SSEEvent(
        data=orjson.dumps(
            {
                "id": "chatcmpl-mock",
                "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
            }
        ).decode()
    )
    note = SSEEvent(data="not-json")
    named = SSEEvent(data="hello", event="message", id="7")
    output, _ = await run_processor(hook, [finish_event, note, named])
    assert output == [finish_event, note, named]


async def test_redaction_state_is_per_request_context() -> None:
    hook = SplitTokenRedactionHook()
    pipeline = HookPipeline([hook])
    hooks = pipeline.hooks_for_names([hook.name])
    ctx_a = HookContext(request_id="a")
    ctx_b = HookContext(request_id="b")
    proc_a = StreamHookProcessor(pipeline, hooks, ctx_a)
    proc_b = StreamHookProcessor(pipeline, hooks, ctx_b)
    await proc_a.process([chunk_event("prefix " + CANARY)])
    out_b = await proc_b.process([chunk_event("hello")])
    assert contents_from_output(out_b) == ""
    assert out_b[0].data != CANARY
    flush_a = await proc_a.finish()
    flush_b = await proc_b.finish()
    assert CANARY not in b"".join(encode_item(e) for e in flush_a).decode()
    assert contents_from_output(flush_a) == "prefix [REDACTED]"
    assert contents_from_output(flush_b) == "hello"


async def test_pending_buffer_limit_fails_closed_for_continuing_match() -> None:
    hook = SplitTokenRedactionHook(holdback_window=4, max_pending_chars=32)
    pipeline = HookPipeline([hook])
    hooks = pipeline.hooks_for_names([hook.name])
    ctx = HookContext(request_id="bounded")
    processor = StreamHookProcessor(pipeline, hooks, ctx)
    await processor.process([chunk_event("sk-")])
    await processor.process([chunk_event("a" * 12)])
    await processor.process([chunk_event("a" * 12)])
    with pytest.raises(HookFailure) as excinfo:
        await processor.process([chunk_event("a" * 12)])
    assert excinfo.value.hook_name == "secret-redaction"
    state = ctx.state["secret-redaction"]
    assert all(len(pending) <= 32 for pending in state.pending.values())


async def test_large_safe_chunk_releases_without_exceeding_pending_limit() -> None:
    hook = SplitTokenRedactionHook(holdback_window=4, max_pending_chars=16)
    text = "A" * 100
    output, _ = await run_processor(hook, [chunk_event(text), SSEEvent(data="[DONE]")])
    assert contents_from_output(output) == text


def test_invalid_hook_options_rejected() -> None:
    with pytest.raises(ValueError):
        SplitTokenRedactionHook(holdback_window=0)
    with pytest.raises(ValueError):
        SplitTokenRedactionHook(max_pending_chars=0)
    with pytest.raises(ValueError):
        SplitTokenRedactionHook(max_pending_chars=True)
    with pytest.raises(ValueError):
        SplitTokenRedactionHook(max_pending_chars="10")
    with pytest.raises(ValueError):
        SplitTokenRedactionHook(pattern="[")
    with pytest.raises(ValueError):
        SplitTokenRedactionHook(pattern="")
    with pytest.raises(ValueError):
        SplitTokenRedactionHook(pattern=".*")
    with pytest.raises(ValueError):
        SplitTokenRedactionHook(pattern="a*")
    assert SplitTokenRedactionHook().max_pending_chars == 4096


async def test_parser_to_processor_pipeline_end_to_end() -> None:
    # Verify the hook consumes WHATWG-parsed events from split wire chunks.
    raw = (
        b"\xef\xbb\xbf"
        + sse_data("sk-te").replace(b"\n", b"\r\n")
        + sse_data("st-abc")
        + sse_data("def12345")
        + b"data: [DONE]\r\n\r\n"
    )
    parser = SSEParser()
    hook = SplitTokenRedactionHook()
    pipeline = HookPipeline([hook])
    hooks = pipeline.hooks_for_names([hook.name])
    ctx = HookContext(request_id="wire")
    processor = StreamHookProcessor(pipeline, hooks, ctx)
    collected = bytearray()
    split = len(raw) // 2
    for chunk in (raw[:split], raw[split:]):
        items = parser.feed(chunk)
        for item in await processor.process(items):
            collected.extend(encode_item(item))
    parser.finish()
    for item in await processor.finish():
        collected.extend(encode_item(item))
    rendered = bytes(collected)
    assert b"sk-test-abcdef12345" not in rendered
    assert b"[REDACTED]" in rendered
    assert rendered.rstrip().endswith(b"data: [DONE]")
