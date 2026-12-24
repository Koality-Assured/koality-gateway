"""In-process hook pipeline."""

from .base import (
    FAIL_CLOSED,
    FAIL_OPEN,
    PHASES,
    Hook,
    HookContext,
    HookFailure,
    invoke_hook,
)
from .factory import build_hooks
from .pipeline import HookPipeline, StreamHookProcessor
from .redaction import SplitTokenRedactionHook
from .telemetry import TelemetryItem, TelemetryQueue, TelemetryRecordingHook

__all__ = [
    "FAIL_CLOSED",
    "FAIL_OPEN",
    "PHASES",
    "Hook",
    "HookContext",
    "HookFailure",
    "HookPipeline",
    "SplitTokenRedactionHook",
    "StreamHookProcessor",
    "TelemetryItem",
    "TelemetryQueue",
    "TelemetryRecordingHook",
    "build_hooks",
    "invoke_hook",
]
