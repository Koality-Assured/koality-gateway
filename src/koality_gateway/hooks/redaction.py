"""Reference split-token secret redaction hook for OpenAI Chat Completions SSE."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any

import orjson

from ..sse import SSEEvent
from .base import FAIL_CLOSED, Hook, HookContext

DEFAULT_HOLDBACK_WINDOW = 64
DEFAULT_MAX_PENDING_CHARS = 4096
DEFAULT_PATTERN = r"sk-[A-Za-z0-9_-]{8,}"
DEFAULT_REPLACEMENT = "[REDACTED]"


def compile_redaction_pattern(pattern: str) -> re.Pattern[str]:
    """Compile a redaction pattern and reject empty-string matches."""
    if not isinstance(pattern, str) or not pattern:
        raise ValueError("pattern must be a non-empty regular expression string")
    try:
        compiled = re.compile(pattern)
    except re.error as exc:
        raise ValueError(f"invalid regular expression: {exc}") from exc
    if compiled.search("") is not None:
        raise ValueError("redaction pattern must not match the empty string")
    return compiled


@dataclass
class _RedactionState:
    pending: dict[int, str] = field(default_factory=dict)
    last_id: str | None = None
    last_created: int | None = None
    last_model: str | None = None


class SplitTokenRedactionHook(Hook):
    """Redact ``sk-...`` tokens in streaming OpenAI ``delta.content`` text.

    Holds back a trailing window of characters per choice index so a token split
    across SSE deltas is evaluated as one string before any of it is emitted.
    A match that crosses the release boundary is held in full until the token
    ends. Held text is redacted and flushed on ``[DONE]`` or at stream end.
    """

    def __init__(
        self,
        name: str = "secret-redaction",
        *,
        holdback_window: int = DEFAULT_HOLDBACK_WINDOW,
        max_pending_chars: int = DEFAULT_MAX_PENDING_CHARS,
        pattern: str = DEFAULT_PATTERN,
        replacement: str = DEFAULT_REPLACEMENT,
    ) -> None:
        super().__init__(
            name=name,
            phases=frozenset({"on_response_chunk"}),
            mutating=True,
            fail_policy=FAIL_CLOSED,
        )
        if isinstance(holdback_window, bool) or not isinstance(holdback_window, int):
            raise ValueError("holdback_window must be an integer")
        if holdback_window < 1:
            raise ValueError("holdback_window must be >= 1")
        if isinstance(max_pending_chars, bool) or not isinstance(max_pending_chars, int):
            raise ValueError("max_pending_chars must be an integer")
        if max_pending_chars < 1:
            raise ValueError("max_pending_chars must be >= 1")
        if not isinstance(replacement, str):
            raise ValueError("replacement must be a string")
        self._regex = compile_redaction_pattern(pattern)
        self._window = holdback_window
        self.max_pending_chars = max_pending_chars
        self._replacement = replacement

    def _state(self, ctx: HookContext) -> _RedactionState:
        state = ctx.state.get(self.name)
        if not isinstance(state, _RedactionState):
            state = _RedactionState()
            ctx.state[self.name] = state
        return state

    def _redact(self, text: str) -> str:
        return self._regex.sub(self._replacement, text)

    def _set_pending(self, state: _RedactionState, index: int, pending: str) -> None:
        if len(pending) > self.max_pending_chars:
            state.pending.pop(index, None)
            raise ValueError("redaction pending buffer limit exceeded")
        if pending:
            state.pending[index] = pending
        else:
            state.pending.pop(index, None)

    def _release(self, state: _RedactionState, index: int, content: str) -> str:
        pending = state.pending.get(index, "") + content
        if len(pending) <= self._window:
            self._set_pending(state, index, pending)
            return ""
        release_end = len(pending) - self._window
        for match in self._regex.finditer(pending):
            if match.start() >= release_end:
                break
            if match.end() > release_end:
                release_end = match.start()
                break
        if release_end <= 0:
            self._set_pending(state, index, pending)
            return ""
        emit_raw = pending[:release_end]
        self._set_pending(state, index, pending[release_end:])
        return self._redact(emit_raw)

    def _flush(self, state: _RedactionState) -> list[SSEEvent]:
        events: list[SSEEvent] = []
        for index in sorted(state.pending):
            text = state.pending[index]
            if not text:
                continue
            redacted = self._redact(text)
            chunk: dict[str, Any] = {
                "id": state.last_id or "chatcmpl-koality",
                "object": "chat.completion.chunk",
                "created": state.last_created if state.last_created is not None else 0,
                "model": state.last_model or "",
                "choices": [
                    {
                        "index": index,
                        "delta": {"content": redacted},
                        "finish_reason": None,
                    }
                ],
            }
            events.append(SSEEvent(data=orjson.dumps(chunk).decode("utf-8")))
        state.pending.clear()
        return events

    async def on_response_chunk(
        self, ctx: HookContext, event: SSEEvent
    ) -> SSEEvent | list[SSEEvent]:
        state = self._state(ctx)
        if event.data.strip() == "[DONE]":
            flushed = self._flush(state)
            return [*flushed, event]
        if not event.data.lstrip().startswith("{"):
            return event
        try:
            obj = orjson.loads(event.data)
        except ValueError:
            return event
        if not isinstance(obj, dict):
            return event
        if isinstance(obj.get("id"), str):
            state.last_id = obj["id"]
        if isinstance(obj.get("created"), int) and not isinstance(obj.get("created"), bool):
            state.last_created = obj["created"]
        if isinstance(obj.get("model"), str):
            state.last_model = obj["model"]
        choices = obj.get("choices")
        if not isinstance(choices, list):
            return event
        changed = False
        for choice in choices:
            if not isinstance(choice, dict):
                continue
            delta = choice.get("delta")
            if not isinstance(delta, dict):
                continue
            content = delta.get("content")
            if not isinstance(content, str):
                continue
            raw_index = choice.get("index", 0)
            index = (
                raw_index if isinstance(raw_index, int) and not isinstance(raw_index, bool) else 0
            )
            emitted = self._release(state, index, content)
            if emitted != content:
                delta["content"] = emitted
                changed = True
        if not changed:
            return event
        return SSEEvent(
            data=orjson.dumps(obj).decode("utf-8"),
            event=event.event,
            id=event.id,
            retry=event.retry,
        )

    async def on_response_end(self, ctx: HookContext) -> list[SSEEvent]:
        state = ctx.state.get(self.name)
        if not isinstance(state, _RedactionState):
            return []
        return self._flush(state)
