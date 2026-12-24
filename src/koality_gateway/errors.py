"""OpenAI-compatible error payloads and canonical mid-stream hook failure frame."""

from __future__ import annotations

from typing import Any

import orjson
from starlette.responses import Response

# Emitted exactly once when a fail-closed response hook fails after streaming
# has started. No ``event:`` line and no trailing ``data: [DONE]``.
MIDSTREAM_HOOK_ERROR_FRAME = (
    b'data: {"error":{"message":"response hook failed",'
    b'"type":"gateway_hook_error","code":"hook_failed"}}\n\n'
)


def error_payload(
    message: str,
    *,
    error_type: str = "invalid_request_error",
    code: str | None = None,
    param: str | None = None,
) -> dict[str, Any]:
    return {
        "error": {
            "message": message,
            "type": error_type,
            "param": param,
            "code": code,
        }
    }


def json_response(
    payload: Any,
    *,
    status_code: int = 200,
    headers: dict[str, str] | None = None,
) -> Response:
    return Response(
        content=orjson.dumps(payload),
        status_code=status_code,
        headers=headers,
        media_type="application/json",
    )


def error_response(
    message: str,
    *,
    status_code: int,
    error_type: str = "invalid_request_error",
    code: str | None = None,
    param: str | None = None,
) -> Response:
    return json_response(
        error_payload(message, error_type=error_type, code=code, param=param),
        status_code=status_code,
    )
