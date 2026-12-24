"""Hook contract, phases, and shared invocation helper."""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Any

logger = logging.getLogger("koality_gateway.hooks")

PHASES: tuple[str, ...] = (
    "on_request_headers",
    "on_request_body",
    "on_route_select",
    "on_upstream_error",
    "on_response_headers",
    "on_response_chunk",
    "on_telemetry",
)

FAIL_CLOSED = "fail_closed"
FAIL_OPEN = "fail_open"
FAIL_POLICIES = (FAIL_CLOSED, FAIL_OPEN)


@dataclass
class HookContext:
    """Per-request context shared across hooks; state is private to a hook name."""

    request_id: str
    method: str = ""
    path: str = ""
    model: str = ""
    route_name: str | None = None
    stream: bool = False
    state: dict[str, Any] = field(default_factory=dict)


class HookFailure(Exception):
    """A fail-closed hook raised. Carries no payload or secret material."""

    def __init__(self, phase: str, hook_name: str) -> None:
        super().__init__(f"hook {hook_name!r} failed in {phase}")
        self.phase = phase
        self.hook_name = hook_name


class Hook:
    """Base contract for in-process async hooks.

    Subclasses declare ``phases`` and implement an async method per phase:
    ``on_request_headers(ctx, headers)``, ``on_request_body(ctx, body)``,
    ``on_route_select(ctx, selected_route)``, ``on_upstream_error(ctx, status,
    error)``, ``on_response_headers(ctx, headers)``, ``on_response_chunk(ctx,
    event)``, and ``on_telemetry(ctx, event)``. Chunk hooks may also implement
    ``on_response_end(ctx)`` to flush buffered state at stream end.

    Mutating hooks return replacement values; read-only hooks have any return
    value ignored by the dispatcher.
    """

    def __init__(
        self,
        *,
        name: str,
        phases: frozenset[str],
        mutating: bool,
        fail_policy: str,
    ) -> None:
        if not name:
            raise ValueError("hook name must not be empty")
        unknown = phases - set(PHASES)
        if unknown:
            raise ValueError(f"unknown hook phase(s): {sorted(unknown)}")
        if not phases:
            raise ValueError("hook must declare at least one phase")
        if not isinstance(mutating, bool):
            raise TypeError("mutating must be a bool")
        if fail_policy not in FAIL_POLICIES:
            raise ValueError(f"fail_policy must be one of {FAIL_POLICIES}")
        self.name = name
        self.phases = frozenset(phases)
        self.mutating = mutating
        self.fail_policy = fail_policy

    def validate_handlers(self) -> None:
        for phase in self.phases:
            handler = getattr(self, phase, None)
            if not callable(handler):
                raise ValueError(
                    f"hook {self.name!r} declares phase {phase!r} without implementing it"
                )


async def invoke_hook(
    hook: Hook,
    phase: str,
    ctx: HookContext,
    *args: Any,
) -> Any:
    """Call one phase handler, applying the hook's failure policy.

    Fail-open errors are logged by hook name, phase, and exception type only;
    exception messages and payloads are never logged.
    """
    handler = getattr(hook, phase, None)
    if handler is None:
        return None
    try:
        result = await handler(ctx, *args)
    except Exception as exc:
        if hook.fail_policy == FAIL_CLOSED:
            raise HookFailure(phase, hook.name) from exc
        logger.warning(
            "hook %s failed in %s (fail_open, ignored): %s",
            hook.name,
            phase,
            type(exc).__name__,
        )
        return None
    if not hook.mutating:
        return None
    return result
