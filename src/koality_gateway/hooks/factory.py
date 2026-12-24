"""Build in-process hook instances from validated configuration."""

from __future__ import annotations

from collections.abc import Sequence
from typing import TYPE_CHECKING

from .base import Hook
from .redaction import (
    DEFAULT_HOLDBACK_WINDOW,
    DEFAULT_MAX_PENDING_CHARS,
    DEFAULT_PATTERN,
    DEFAULT_REPLACEMENT,
    SplitTokenRedactionHook,
)
from .telemetry import TelemetryRecordingHook

if TYPE_CHECKING:
    from ..config import HookConfig


def build_hooks(hook_configs: Sequence[HookConfig]) -> list[Hook]:
    hooks: list[Hook] = []
    for hook_config in hook_configs:
        if hook_config.type == "secret-redaction":
            hooks.append(
                SplitTokenRedactionHook(
                    name=hook_config.name,
                    holdback_window=hook_config.holdback_window or DEFAULT_HOLDBACK_WINDOW,
                    max_pending_chars=(
                        hook_config.max_pending_chars
                        if hook_config.max_pending_chars is not None
                        else DEFAULT_MAX_PENDING_CHARS
                    ),
                    pattern=hook_config.pattern or DEFAULT_PATTERN,
                    replacement=(
                        hook_config.replacement
                        if hook_config.replacement is not None
                        else DEFAULT_REPLACEMENT
                    ),
                )
            )
        elif hook_config.type == "telemetry":
            hooks.append(
                TelemetryRecordingHook(
                    name=hook_config.name,
                    max_events=hook_config.max_events or 100,
                )
            )
        else:
            raise ValueError(f"unknown hook type {hook_config.type!r}")
    return hooks
