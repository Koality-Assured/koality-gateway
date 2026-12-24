"""POC configuration model, JSON loading, CLI/env overrides, and validation."""

from __future__ import annotations

import dataclasses
import ipaddress
import json
import math
import os
import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal
from urllib.parse import urlsplit

from .hooks.redaction import compile_redaction_pattern

ENV_PREFIX = "KOALITY_GATEWAY_"
LOG_LEVELS = ("critical", "error", "warning", "info", "debug", "trace")
HOOK_TYPES = ("secret-redaction", "telemetry")
_ENV_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_MAX_TARGETS = 3


class ConfigError(ValueError):
    """Raised for invalid configuration, environment, or CLI values."""


@dataclass(frozen=True)
class TimeoutConfig:
    connect: float = 5.0
    write: float = 10.0
    pool: float = 5.0
    read: float = 120.0


@dataclass(frozen=True)
class TargetConfig:
    base_url: str
    api_key_env: str | None = None


@dataclass(frozen=True)
class RouteConfig:
    name: str
    prefix: str
    targets: tuple[TargetConfig, ...]
    strip_prefix: bool = True
    hooks: tuple[str, ...] = ()


@dataclass(frozen=True)
class HookConfig:
    name: str
    type: str
    holdback_window: int | None = None
    max_pending_chars: int | None = None
    pattern: str | None = None
    replacement: str | None = None
    max_events: int | None = None


@dataclass(frozen=True)
class ModelsConfig:
    mode: Literal["passthrough", "synthesize"] = "synthesize"
    route: str | None = None
    models: tuple[str, ...] = ()


@dataclass(frozen=True)
class GatewayConfig:
    host: str = "127.0.0.1"
    port: int = 8080
    routes: tuple[RouteConfig, ...] = ()
    hooks: tuple[HookConfig, ...] = ()
    models: ModelsConfig = dataclasses.field(default_factory=ModelsConfig)
    timeouts: TimeoutConfig = dataclasses.field(default_factory=TimeoutConfig)
    upstream_max_connections: int = 500
    upstream_max_keepalive_connections: int = 20
    telemetry_queue_maxsize: int = 128
    forwarded_allow_ips: str = "127.0.0.1,::1"
    timeout_graceful_shutdown: int = 45
    timeout_lame_duck: int = 0
    allow_unauthenticated_non_loopback: bool = False
    log_level: str = "info"
    access_log: bool = False


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


def _as_dict(value: Any, where: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ConfigError(f"{where}: expected an object")
    return value


def _check_keys(
    data: Mapping[str, Any],
    *,
    where: str,
    required: set[str] | frozenset[str],
    allowed: set[str] | frozenset[str],
) -> None:
    missing = sorted(set(required) - set(data))
    if missing:
        raise ConfigError(f"{where}: missing required key(s): {', '.join(missing)}")
    unknown = sorted(set(data) - set(allowed))
    if unknown:
        raise ConfigError(f"{where}: unknown key(s): {', '.join(unknown)}")


def _expect_str(value: Any, where: str, *, allow_empty: bool = False) -> str:
    if not isinstance(value, str) or (not allow_empty and not value):
        raise ConfigError(f"{where}: expected a non-empty string")
    return value


def _expect_bool(value: Any, where: str) -> bool:
    if not isinstance(value, bool):
        raise ConfigError(f"{where}: expected a boolean")
    return value


def _expect_int(value: Any, where: str, *, minimum: int, maximum: int | None = None) -> int:
    if not _is_int(value):
        raise ConfigError(f"{where}: expected an integer")
    if value < minimum or (maximum is not None and value > maximum):
        bounds = f">= {minimum}" if maximum is None else f"between {minimum} and {maximum}"
        raise ConfigError(f"{where}: expected an integer {bounds}")
    return value


def _expect_positive_number(value: Any, where: str) -> float:
    if not _is_number(value) or value <= 0:
        raise ConfigError(f"{where}: expected a positive number")
    return float(value)


def validate_base_url(value: Any, where: str) -> str:
    url = _expect_str(value, where)
    try:
        parsed = urlsplit(url)
        _ = parsed.port
    except ValueError as exc:
        raise ConfigError(f"{where}: invalid URL: {exc}") from exc
    if parsed.scheme not in ("http", "https"):
        raise ConfigError(f"{where}: URL scheme must be http or https")
    if not parsed.netloc or not parsed.hostname:
        raise ConfigError(f"{where}: URL must include a host")
    if parsed.username is not None or parsed.password is not None:
        raise ConfigError(f"{where}: embedded credentials are not allowed in base_url")
    if parsed.query or parsed.fragment:
        raise ConfigError(f"{where}: base_url must not contain a query string or fragment")
    return url.rstrip("/")


def validate_env_name(value: Any, where: str) -> str:
    name = _expect_str(value, where)
    if not _ENV_NAME_RE.match(name):
        raise ConfigError(f"{where}: expected an environment variable name")
    return name


def validate_forwarded_allow_ips(value: Any, where: str = "forwarded_allow_ips") -> str:
    raw = _expect_str(value, where)
    tokens = [token.strip() for token in raw.split(",")]
    if not tokens or any(not token for token in tokens):
        raise ConfigError(f"{where}: expected a comma-separated list of IPs or CIDRs")
    for token in tokens:
        if token == "*":
            raise ConfigError(f"{where}: wildcard '*' is not allowed")
        try:
            ipaddress.ip_network(token, strict=False)
        except ValueError as exc:
            raise ConfigError(f"{where}: invalid IP or CIDR {token!r}") from exc
    return ",".join(tokens)


def _parse_target(item: Any, where: str) -> TargetConfig:
    data = _as_dict(item, where)
    _check_keys(data, where=where, required={"base_url"}, allowed={"base_url", "api_key_env"})
    base_url = validate_base_url(data["base_url"], f"{where}.base_url")
    api_key_env: str | None = None
    if "api_key_env" in data:
        api_key_env = validate_env_name(data["api_key_env"], f"{where}.api_key_env")
    return TargetConfig(base_url=base_url, api_key_env=api_key_env)


def _parse_route(item: Any, where: str) -> RouteConfig:
    data = _as_dict(item, where)
    _check_keys(
        data,
        where=where,
        required={"name", "prefix", "targets"},
        allowed={"name", "prefix", "targets", "strip_prefix", "hooks"},
    )
    name = _expect_str(data["name"], f"{where}.name")
    prefix = _expect_str(data["prefix"], f"{where}.prefix")
    raw_targets = data["targets"]
    if not isinstance(raw_targets, list) or not raw_targets:
        raise ConfigError(f"{where}.targets: expected a non-empty list")
    if len(raw_targets) > _MAX_TARGETS:
        raise ConfigError(f"{where}.targets: at most {_MAX_TARGETS} targets are allowed")
    targets = tuple(
        _parse_target(target, f"{where}.targets[{index}]")
        for index, target in enumerate(raw_targets)
    )
    strip_prefix = True
    if "strip_prefix" in data:
        strip_prefix = _expect_bool(data["strip_prefix"], f"{where}.strip_prefix")
    raw_hooks = data.get("hooks", [])
    if not isinstance(raw_hooks, list) or any(not isinstance(h, str) or not h for h in raw_hooks):
        raise ConfigError(f"{where}.hooks: expected a list of hook names")
    return RouteConfig(
        name=name,
        prefix=prefix,
        targets=targets,
        strip_prefix=strip_prefix,
        hooks=tuple(raw_hooks),
    )


def _parse_hook(item: Any, where: str) -> HookConfig:
    data = _as_dict(item, where)
    _check_keys(data, where=where, required={"name", "type"}, allowed=set(data))
    name = _expect_str(data["name"], f"{where}.name")
    hook_type = _expect_str(data["type"], f"{where}.type")
    if hook_type == "secret-redaction":
        _check_keys(
            data,
            where=where,
            required={"name", "type"},
            allowed={
                "name",
                "type",
                "holdback_window",
                "max_pending_chars",
                "pattern",
                "replacement",
            },
        )
        holdback_window = None
        if "holdback_window" in data:
            holdback_window = _expect_int(
                data["holdback_window"], f"{where}.holdback_window", minimum=1
            )
        max_pending_chars = None
        if "max_pending_chars" in data:
            max_pending_chars = _expect_int(
                data["max_pending_chars"], f"{where}.max_pending_chars", minimum=1
            )
        pattern = None
        if "pattern" in data:
            pattern = _expect_str(data["pattern"], f"{where}.pattern")
            try:
                compile_redaction_pattern(pattern)
            except ValueError as exc:
                raise ConfigError(f"{where}.pattern: {exc}") from exc
        replacement = None
        if "replacement" in data:
            if not isinstance(data["replacement"], str):
                raise ConfigError(f"{where}.replacement: expected a string")
            replacement = data["replacement"]
        return HookConfig(
            name=name,
            type=hook_type,
            holdback_window=holdback_window,
            max_pending_chars=max_pending_chars,
            pattern=pattern,
            replacement=replacement,
        )
    if hook_type == "telemetry":
        _check_keys(
            data,
            where=where,
            required={"name", "type"},
            allowed={"name", "type", "max_events"},
        )
        max_events = None
        if "max_events" in data:
            max_events = _expect_int(data["max_events"], f"{where}.max_events", minimum=1)
        return HookConfig(name=name, type=hook_type, max_events=max_events)
    raise ConfigError(f"{where}.type: unknown hook type {hook_type!r}")


def _parse_models(data: Any, where: str) -> ModelsConfig:
    obj = _as_dict(data, where)
    if "mode" not in obj:
        raise ConfigError(f"{where}: missing required key(s): mode")
    mode = obj["mode"]
    if mode == "passthrough":
        _check_keys(obj, where=where, required={"mode", "route"}, allowed={"mode", "route"})
        route = _expect_str(obj["route"], f"{where}.route")
        return ModelsConfig(mode="passthrough", route=route)
    if mode == "synthesize":
        _check_keys(obj, where=where, required={"mode"}, allowed={"mode", "models"})
        raw_models = obj.get("models", [])
        if not isinstance(raw_models, list):
            raise ConfigError(f"{where}.models: expected a list of model ids")
        models: list[str] = []
        for index, model_id in enumerate(raw_models):
            models.append(_expect_str(model_id, f"{where}.models[{index}]"))
        return ModelsConfig(mode="synthesize", models=tuple(models))
    raise ConfigError(f"{where}.mode: expected 'passthrough' or 'synthesize'")


def _parse_timeouts(data: Any, where: str) -> TimeoutConfig:
    obj = _as_dict(data, where)
    _check_keys(
        obj,
        where=where,
        required=set(),
        allowed={"connect", "write", "pool", "read"},
    )
    defaults = TimeoutConfig()
    return TimeoutConfig(
        connect=_expect_positive_number(obj["connect"], f"{where}.connect")
        if "connect" in obj
        else defaults.connect,
        write=_expect_positive_number(obj["write"], f"{where}.write")
        if "write" in obj
        else defaults.write,
        pool=_expect_positive_number(obj["pool"], f"{where}.pool")
        if "pool" in obj
        else defaults.pool,
        read=_expect_positive_number(obj["read"], f"{where}.read")
        if "read" in obj
        else defaults.read,
    )


def parse_config(data: Any) -> GatewayConfig:
    """Parse and validate a config object into ``GatewayConfig``."""
    obj = _as_dict(data, "config")
    _check_keys(
        obj,
        where="config",
        required={"routes"},
        allowed={
            "host",
            "port",
            "routes",
            "hooks",
            "models",
            "upstream",
            "telemetry",
            "forwarded_allow_ips",
            "timeout_graceful_shutdown",
            "timeout_lame_duck",
            "allow_unauthenticated_non_loopback",
            "log_level",
            "access_log",
        },
    )
    host = _expect_str(obj.get("host", "127.0.0.1"), "host")
    port = _expect_int(obj.get("port", 8080), "port", minimum=1, maximum=65535)
    raw_routes = obj["routes"]
    if not isinstance(raw_routes, list) or not raw_routes:
        raise ConfigError("routes: expected a non-empty list")
    routes = tuple(
        _parse_route(route, f"routes[{index}]") for index, route in enumerate(raw_routes)
    )
    raw_hooks = obj.get("hooks", [])
    if not isinstance(raw_hooks, list):
        raise ConfigError("hooks: expected a list")
    hooks = tuple(_parse_hook(hook, f"hooks[{index}]") for index, hook in enumerate(raw_hooks))
    models = _parse_models(obj["models"], "models") if "models" in obj else ModelsConfig()

    defaults = GatewayConfig()
    upstream_obj = _as_dict(obj.get("upstream", {}), "upstream")
    _check_keys(
        upstream_obj,
        where="upstream",
        required=set(),
        allowed={"max_connections", "max_keepalive_connections", "timeout"},
    )
    max_connections = (
        _expect_int(upstream_obj["max_connections"], "upstream.max_connections", minimum=1)
        if "max_connections" in upstream_obj
        else defaults.upstream_max_connections
    )
    max_keepalive = (
        _expect_int(
            upstream_obj["max_keepalive_connections"],
            "upstream.max_keepalive_connections",
            minimum=0,
        )
        if "max_keepalive_connections" in upstream_obj
        else defaults.upstream_max_keepalive_connections
    )
    timeouts = (
        _parse_timeouts(upstream_obj["timeout"], "upstream.timeout")
        if "timeout" in upstream_obj
        else TimeoutConfig()
    )
    telemetry_obj = _as_dict(obj.get("telemetry", {}), "telemetry")
    _check_keys(
        telemetry_obj,
        where="telemetry",
        required=set(),
        allowed={"queue_maxsize"},
    )
    telemetry_maxsize = (
        _expect_int(telemetry_obj["queue_maxsize"], "telemetry.queue_maxsize", minimum=1)
        if "queue_maxsize" in telemetry_obj
        else defaults.telemetry_queue_maxsize
    )
    forwarded = validate_forwarded_allow_ips(
        obj.get("forwarded_allow_ips", defaults.forwarded_allow_ips)
    )
    timeout_graceful_shutdown = _expect_int(
        obj.get("timeout_graceful_shutdown", defaults.timeout_graceful_shutdown),
        "timeout_graceful_shutdown",
        minimum=0,
    )
    timeout_lame_duck = _expect_int(
        obj.get("timeout_lame_duck", defaults.timeout_lame_duck),
        "timeout_lame_duck",
        minimum=0,
    )
    allow_non_loopback = _expect_bool(
        obj.get(
            "allow_unauthenticated_non_loopback",
            defaults.allow_unauthenticated_non_loopback,
        ),
        "allow_unauthenticated_non_loopback",
    )
    log_level = _expect_str(obj.get("log_level", defaults.log_level), "log_level").lower()
    access_log = _expect_bool(obj.get("access_log", defaults.access_log), "access_log")
    config = GatewayConfig(
        host=host,
        port=port,
        routes=routes,
        hooks=hooks,
        models=models,
        timeouts=timeouts,
        upstream_max_connections=max_connections,
        upstream_max_keepalive_connections=max_keepalive,
        telemetry_queue_maxsize=telemetry_maxsize,
        forwarded_allow_ips=forwarded,
        timeout_graceful_shutdown=timeout_graceful_shutdown,
        timeout_lame_duck=timeout_lame_duck,
        allow_unauthenticated_non_loopback=allow_non_loopback,
        log_level=log_level,
        access_log=access_log,
    )
    validate_config(config)
    return config


def validate_config(config: GatewayConfig) -> None:
    """Validate dataclass-level invariants (also used after CLI/env overrides)."""
    if not isinstance(config.host, str) or not config.host.strip():
        raise ConfigError("host: expected a non-empty string")
    if not _is_int(config.port) or not 1 <= config.port <= 65535:
        raise ConfigError("port: expected an integer between 1 and 65535")
    if not config.routes:
        raise ConfigError("routes: expected at least one route")
    route_names: set[str] = set()
    prefixes: set[str] = set()
    for route in config.routes:
        if not route.name or route.name in route_names:
            raise ConfigError(f"routes: duplicate or empty route name {route.name!r}")
        if not route.prefix:
            raise ConfigError(f"route {route.name!r}: prefix must not be empty")
        if route.prefix in prefixes:
            raise ConfigError(f"route {route.name!r}: duplicate prefix {route.prefix!r}")
        if not route.targets or len(route.targets) > _MAX_TARGETS:
            raise ConfigError(
                f"route {route.name!r}: expected 1 to {_MAX_TARGETS} upstream targets"
            )
        for target in route.targets:
            validate_base_url(target.base_url, f"route {route.name!r} base_url")
            if target.api_key_env is not None:
                validate_env_name(target.api_key_env, f"route {route.name!r} api_key_env")
        if not isinstance(route.strip_prefix, bool):
            raise ConfigError(f"route {route.name!r}: strip_prefix must be a boolean")
        route_names.add(route.name)
        prefixes.add(route.prefix)
    hook_names: set[str] = set()
    for hook in config.hooks:
        if not hook.name or hook.name in hook_names:
            raise ConfigError(f"hooks: duplicate or empty hook name {hook.name!r}")
        if hook.type not in HOOK_TYPES:
            raise ConfigError(f"hook {hook.name!r}: unknown type {hook.type!r}")
        if hook.type == "secret-redaction":
            if hook.holdback_window is not None and (
                not _is_int(hook.holdback_window) or hook.holdback_window < 1
            ):
                raise ConfigError(f"hook {hook.name!r}: holdback_window must be >= 1")
            if hook.max_pending_chars is not None and (
                not _is_int(hook.max_pending_chars) or hook.max_pending_chars < 1
            ):
                raise ConfigError(f"hook {hook.name!r}: max_pending_chars must be >= 1")
            if hook.pattern is not None:
                try:
                    compile_redaction_pattern(hook.pattern)
                except ValueError as exc:
                    raise ConfigError(f"hook {hook.name!r}: invalid pattern: {exc}") from exc
            if hook.max_events is not None:
                raise ConfigError(f"hook {hook.name!r}: max_events is only valid for telemetry")
        elif hook.type == "telemetry":
            if hook.max_events is not None and (
                not _is_int(hook.max_events) or hook.max_events < 1
            ):
                raise ConfigError(f"hook {hook.name!r}: max_events must be >= 1")
            if (
                hook.holdback_window is not None
                or hook.max_pending_chars is not None
                or hook.pattern is not None
                or hook.replacement is not None
            ):
                raise ConfigError(
                    f"hook {hook.name!r}: redaction options are not valid for telemetry"
                )
        hook_names.add(hook.name)
    for route in config.routes:
        for hook_name in route.hooks:
            if hook_name not in hook_names:
                raise ConfigError(f"route {route.name!r}: references unknown hook {hook_name!r}")
    if config.models.mode == "passthrough":
        if config.models.route is None or config.models.route not in route_names:
            raise ConfigError("models.route: must name a configured route")
    elif config.models.mode == "synthesize":
        if any(not isinstance(model_id, str) or not model_id for model_id in config.models.models):
            raise ConfigError("models.models: expected non-empty model id strings")
    else:
        raise ConfigError("models.mode: expected 'passthrough' or 'synthesize'")
    for value, name in (
        (config.timeouts.connect, "upstream.timeout.connect"),
        (config.timeouts.write, "upstream.timeout.write"),
        (config.timeouts.pool, "upstream.timeout.pool"),
        (config.timeouts.read, "upstream.timeout.read"),
    ):
        if not _is_number(value) or value <= 0:
            raise ConfigError(f"{name}: expected a positive number")
    if not _is_int(config.upstream_max_connections) or config.upstream_max_connections < 1:
        raise ConfigError("upstream.max_connections: expected an integer >= 1")
    if (
        not _is_int(config.upstream_max_keepalive_connections)
        or config.upstream_max_keepalive_connections < 0
    ):
        raise ConfigError("upstream.max_keepalive_connections: expected an integer >= 0")
    if not _is_int(config.telemetry_queue_maxsize) or config.telemetry_queue_maxsize < 1:
        raise ConfigError("telemetry.queue_maxsize: expected an integer >= 1")
    validate_forwarded_allow_ips(config.forwarded_allow_ips)
    if not _is_int(config.timeout_graceful_shutdown) or config.timeout_graceful_shutdown < 0:
        raise ConfigError("timeout_graceful_shutdown: expected an integer >= 0")
    if not _is_int(config.timeout_lame_duck) or config.timeout_lame_duck < 0:
        raise ConfigError("timeout_lame_duck: expected an integer >= 0")
    if not isinstance(config.allow_unauthenticated_non_loopback, bool):
        raise ConfigError("allow_unauthenticated_non_loopback: expected a boolean")
    if not isinstance(config.log_level, str) or config.log_level.lower() not in LOG_LEVELS:
        raise ConfigError(f"log_level: expected one of {', '.join(LOG_LEVELS)}")
    if not isinstance(config.access_log, bool):
        raise ConfigError("access_log: expected a boolean")


def load_config_file(path: str | os.PathLike[str]) -> GatewayConfig:
    config_path = Path(path)
    try:
        text = config_path.read_text(encoding="utf-8")
    except OSError as exc:
        raise ConfigError(f"cannot read config file {config_path}: {exc.strerror or exc}") from exc
    try:
        data = json.loads(text)
    except json.JSONDecodeError as exc:
        raise ConfigError(
            f"config file {config_path} is not valid JSON: {exc.msg} "
            f"(line {exc.lineno}, column {exc.colno})"
        ) from exc
    return parse_config(data)


def is_loopback_host(host: str) -> bool:
    if not isinstance(host, str) or not host.strip():
        return False
    candidate = host.strip()
    if candidate.startswith("[") and candidate.endswith("]"):
        candidate = candidate[1:-1]
    if candidate.lower() == "localhost":
        return True
    try:
        return ipaddress.ip_address(candidate).is_loopback
    except ValueError:
        return False


def validate_bind(config: GatewayConfig) -> None:
    if not is_loopback_host(config.host) and not config.allow_unauthenticated_non_loopback:
        raise ConfigError(
            f"refusing to bind non-loopback host {config.host!r}: this POC has no authentication. "
            "Bind 127.0.0.1/::1 or pass --allow-unauthenticated-non-loopback "
            "(or KOALITY_GATEWAY_ALLOW_UNAUTHENTICATED_NON_LOOPBACK=1) for a "
            "loopback-proxied container or local demo only."
        )


OVERRIDE_FIELDS = (
    "host",
    "port",
    "timeout_graceful_shutdown",
    "timeout_lame_duck",
    "forwarded_allow_ips",
    "allow_unauthenticated_non_loopback",
    "log_level",
)


def _coerce_override(field: str, value: Any, source: str) -> Any:
    if field in ("port", "timeout_graceful_shutdown", "timeout_lame_duck"):
        if _is_int(value):
            return value
        if isinstance(value, str):
            try:
                return int(value.strip(), 10)
            except ValueError as exc:
                raise ConfigError(f"{source}: expected an integer") from exc
        raise ConfigError(f"{source}: expected an integer")
    if field == "allow_unauthenticated_non_loopback":
        if isinstance(value, bool):
            return value
        if isinstance(value, str):
            lowered = value.strip().lower()
            if lowered in ("1", "true", "yes", "on"):
                return True
            if lowered in ("0", "false", "no", "off", ""):
                return False
        raise ConfigError(f"{source}: expected a boolean (true/false/1/0)")
    if field == "host":
        return _expect_str(value, source)
    if field == "forwarded_allow_ips":
        return validate_forwarded_allow_ips(value, source)
    if field == "log_level":
        level = _expect_str(value, source).lower()
        if level not in LOG_LEVELS:
            raise ConfigError(f"{source}: expected one of {', '.join(LOG_LEVELS)}")
        return level
    raise ConfigError(f"{source}: unsupported override")


def read_env_overrides(env: Mapping[str, str]) -> dict[str, Any]:
    overrides: dict[str, Any] = {}
    for field in OVERRIDE_FIELDS:
        env_name = f"{ENV_PREFIX}{field.upper()}"
        raw = env.get(env_name)
        if raw is None:
            continue
        overrides[field] = _coerce_override(field, raw, env_name)
    return overrides


def resolve_config(
    config_path: str | None,
    *,
    cli_overrides: Mapping[str, Any] | None = None,
    env: Mapping[str, str] | None = None,
) -> GatewayConfig:
    environment = os.environ if env is None else env
    path = config_path or environment.get(f"{ENV_PREFIX}CONFIG")
    if not path:
        raise ConfigError(
            "no config file specified: pass --config PATH or set KOALITY_GATEWAY_CONFIG"
        )
    config = load_config_file(path)
    env_overrides = read_env_overrides(environment)
    merged: dict[str, Any] = {}
    for field in OVERRIDE_FIELDS:
        value: Any = None
        if cli_overrides is not None and cli_overrides.get(field) is not None:
            value = _coerce_override(field, cli_overrides[field], f"--{field.replace('_', '-')}")
        elif field in env_overrides:
            value = env_overrides[field]
        if value is not None:
            merged[field] = value
    if merged:
        config = dataclasses.replace(config, **merged)
        validate_config(config)
    return config
