"""Config builders for tests."""

from __future__ import annotations

from typing import Any

from koality_gateway.config import GatewayConfig, parse_config


def target(base_url: str, api_key_env: str | None = None) -> dict[str, Any]:
    data: dict[str, Any] = {"base_url": base_url}
    if api_key_env is not None:
        data["api_key_env"] = api_key_env
    return data


def route(
    name: str,
    prefix: str,
    targets: list[dict[str, Any]],
    *,
    strip_prefix: bool = True,
    hooks: list[str] | None = None,
) -> dict[str, Any]:
    return {
        "name": name,
        "prefix": prefix,
        "targets": targets,
        "strip_prefix": strip_prefix,
        "hooks": hooks or [],
    }


def make_config(
    routes: list[dict[str, Any]],
    *,
    hooks: list[dict[str, Any]] | None = None,
    models: dict[str, Any] | None = None,
    **overrides: Any,
) -> GatewayConfig:
    data: dict[str, Any] = {
        "host": "127.0.0.1",
        "port": 8080,
        "routes": routes,
        "hooks": hooks or [],
        "models": models if models is not None else {"mode": "synthesize", "models": []},
        "log_level": "warning",
        "access_log": False,
        "timeout_graceful_shutdown": 5,
        "timeout_lame_duck": 0,
    }
    data.update(overrides)
    return parse_config(data)


def redaction_hook(name: str = "secret-redaction", **options: Any) -> dict[str, Any]:
    return {"name": name, "type": "secret-redaction", **options}


def telemetry_hook(name: str = "telemetry", **options: Any) -> dict[str, Any]:
    return {"name": name, "type": "telemetry", **options}
