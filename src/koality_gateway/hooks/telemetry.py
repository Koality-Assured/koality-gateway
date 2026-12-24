"""Bounded-queue telemetry sink and reference read-only telemetry hook."""

from __future__ import annotations

import asyncio
import logging
from collections import deque
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from typing import Any

from .base import FAIL_OPEN, Hook, HookContext

logger = logging.getLogger("koality_gateway.telemetry")


class TelemetryQueue:
    """Bounded non-blocking queue. Producers never await the consumer."""

    def __init__(self, maxsize: int) -> None:
        if isinstance(maxsize, bool) or not isinstance(maxsize, int) or maxsize < 1:
            raise ValueError("telemetry queue maxsize must be an integer >= 1")
        self.maxsize = maxsize
        self._queue: asyncio.Queue[Any] = asyncio.Queue(maxsize=maxsize)
        self.enqueued = 0
        self.dropped = 0

    @property
    def size(self) -> int:
        return self._queue.qsize()

    def enqueue(self, item: Any) -> bool:
        try:
            self._queue.put_nowait(item)
        except asyncio.QueueFull:
            self.dropped += 1
            return False
        self.enqueued += 1
        return True

    async def get(self) -> Any:
        return await self._queue.get()

    def task_done(self) -> None:
        self._queue.task_done()

    async def run(self, dispatch: Callable[[Any], Awaitable[None]]) -> None:
        while True:
            item = await self._queue.get()
            try:
                await dispatch(item)
            except Exception as exc:
                logger.warning("telemetry dispatch failed (ignored): %s", type(exc).__name__)
            finally:
                self._queue.task_done()


class TelemetryRecordingHook(Hook):
    """Read-only fail-open telemetry hook keeping a bounded in-memory window."""

    def __init__(self, name: str = "telemetry", *, max_events: int = 100) -> None:
        super().__init__(
            name=name,
            phases=frozenset({"on_telemetry"}),
            mutating=False,
            fail_policy=FAIL_OPEN,
        )
        if isinstance(max_events, bool) or not isinstance(max_events, int) or max_events < 1:
            raise ValueError("max_events must be an integer >= 1")
        self._events: deque[dict[str, Any]] = deque(maxlen=max_events)

    @property
    def events(self) -> tuple[dict[str, Any], ...]:
        return tuple(self._events)

    async def on_telemetry(self, ctx: HookContext, event: dict[str, Any]) -> None:
        self._events.append(dict(event))


@dataclass(frozen=True, slots=True)
class TelemetryItem:
    hooks: Sequence[Hook]
    ctx: HookContext
    event: dict[str, Any]
