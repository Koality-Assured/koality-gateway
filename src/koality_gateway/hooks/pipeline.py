"""In-process 7-phase hook dispatcher and streaming chunk processor."""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from typing import Any

from ..sse import SSEComment, SSEEvent, SSEItem
from .base import PHASES, Hook, HookContext, HookFailure, invoke_hook, logger


class HookPipeline:
    def __init__(self, hooks: Iterable[Hook]) -> None:
        self._hooks = tuple(hooks)
        names: set[str] = set()
        for hook in self._hooks:
            if not isinstance(hook, Hook):
                raise TypeError("hooks must be Hook instances")
            if hook.name in names:
                raise ValueError(f"duplicate hook name {hook.name!r}")
            names.add(hook.name)
            hook.validate_handlers()
        self._by_name = {hook.name: hook for hook in self._hooks}

    @property
    def hooks(self) -> tuple[Hook, ...]:
        return self._hooks

    def hooks_for_names(self, names: Sequence[str]) -> tuple[Hook, ...]:
        result: list[Hook] = []
        for name in names:
            hook = self._by_name.get(name)
            if hook is None:
                raise ValueError(f"unknown hook {name!r}")
            result.append(hook)
        return tuple(result)

    def has_chunk_hooks(self, hooks: Sequence[Hook]) -> bool:
        return any("on_response_chunk" in hook.phases for hook in hooks)

    def has_phase(self, hooks: Sequence[Hook], phase: str) -> bool:
        if phase not in PHASES:
            raise ValueError(f"unknown hook phase {phase!r}")
        return any(phase in hook.phases for hook in hooks)

    async def request_headers(
        self,
        hooks: Sequence[Hook],
        ctx: HookContext,
        headers: list[tuple[str, str]],
    ) -> list[tuple[str, str]]:
        current = headers
        for hook in hooks:
            if "on_request_headers" not in hook.phases:
                continue
            # Hooks only ever see a defensive copy of the header pairs; only a
            # mutating hook's returned replacement list becomes the new value.
            candidate = list(current)
            result = await invoke_hook(hook, "on_request_headers", ctx, candidate)
            if hook.mutating and isinstance(result, list):
                current = result
        return current

    async def request_body(
        self,
        hooks: Sequence[Hook],
        ctx: HookContext,
        body: bytes,
    ) -> bytes:
        current = body
        for hook in hooks:
            if "on_request_body" not in hook.phases:
                continue
            result = await invoke_hook(hook, "on_request_body", ctx, current)
            if isinstance(result, bytes):
                current = result
        return current

    async def route_select(
        self,
        hooks: Sequence[Hook],
        ctx: HookContext,
        selected_route: str,
    ) -> str:
        current = selected_route
        for hook in hooks:
            if "on_route_select" not in hook.phases:
                continue
            result = await invoke_hook(hook, "on_route_select", ctx, current)
            if isinstance(result, str) and result:
                current = result
        return current

    async def upstream_error(
        self,
        hooks: Sequence[Hook],
        ctx: HookContext,
        status: int | None,
        error: str,
    ) -> None:
        for hook in hooks:
            if "on_upstream_error" not in hook.phases:
                continue
            await invoke_hook(hook, "on_upstream_error", ctx, status, error)

    async def response_headers(
        self,
        hooks: Sequence[Hook],
        ctx: HookContext,
        headers: list[tuple[str, str]],
    ) -> list[tuple[str, str]]:
        current = headers
        for hook in hooks:
            if "on_response_headers" not in hook.phases:
                continue
            candidate = list(current)
            result = await invoke_hook(hook, "on_response_headers", ctx, candidate)
            if hook.mutating and isinstance(result, list):
                current = result
        return current

    async def apply_telemetry(
        self,
        hooks: Sequence[Hook],
        ctx: HookContext,
        event: dict[str, Any],
    ) -> None:
        """Dispatch a telemetry event. Telemetry never fails a request."""
        for hook in hooks:
            if "on_telemetry" not in hook.phases:
                continue
            try:
                await hook.on_telemetry(ctx, event)
            except Exception as exc:
                logger.warning(
                    "hook %s failed in on_telemetry (ignored): %s",
                    hook.name,
                    type(exc).__name__,
                )


class StreamHookProcessor:
    """Runs active ``on_response_chunk`` hooks over parsed SSE events."""

    def __init__(
        self,
        pipeline: HookPipeline,
        hooks: Sequence[Hook],
        ctx: HookContext,
    ) -> None:
        self._pipeline = pipeline
        self._chunk_hooks = tuple(h for h in hooks if "on_response_chunk" in h.phases)
        self._ctx = ctx

    @property
    def active(self) -> bool:
        return bool(self._chunk_hooks)

    async def process(self, items: Sequence[SSEItem]) -> list[SSEItem]:
        output: list[SSEItem] = []
        for item in items:
            if isinstance(item, SSEComment):
                output.append(item)
                continue
            current: list[SSEEvent] = [item]
            for hook in self._chunk_hooks:
                next_events: list[SSEEvent] = []
                for event in current:
                    result = await invoke_hook(hook, "on_response_chunk", self._ctx, event)
                    if result is None:
                        next_events.append(event)
                    elif isinstance(result, SSEEvent):
                        next_events.append(result)
                    else:
                        next_events.extend(result)
                current = next_events
            output.extend(current)
        return output

    async def finish(self) -> list[SSEItem]:
        """Flush buffered chunk-hook state at stream end."""
        output: list[SSEItem] = []
        for hook in self._chunk_hooks:
            handler = getattr(hook, "on_response_end", None)
            if handler is None:
                continue
            try:
                result = await handler(self._ctx)
            except Exception as exc:
                if hook.fail_policy == "fail_closed":
                    raise HookFailure("on_response_chunk", hook.name) from exc
                logger.warning(
                    "hook %s failed in on_response_end (fail_open, ignored): %s",
                    hook.name,
                    type(exc).__name__,
                )
                continue
            if hook.mutating and result:
                output.extend(result)
        return output
