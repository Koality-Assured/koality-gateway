"""Configuration parsing, CLI/env overrides, and serve binding policy tests."""

from __future__ import annotations

import dataclasses
import json
import logging
from pathlib import Path
from typing import Any

import pytest

from koality_gateway.cli import build_parser, main, resolve_cli_config
from koality_gateway.config import (
    ConfigError,
    GatewayConfig,
    is_loopback_host,
    load_config_file,
    parse_config,
    resolve_config,
    validate_bind,
    validate_config,
)
from koality_gateway.server import build_uvicorn_config, prepare_server, select_loop

from .support.builders import make_config, redaction_hook, route, target, telemetry_hook

REPO_ROOT = Path(__file__).resolve().parents[1]


def minimal_data(**overrides: Any) -> dict[str, Any]:
    data: dict[str, Any] = {
        "routes": [route("openai", "openai/", [target("https://api.openai.com/v1")])],
        "models": {"mode": "synthesize", "models": ["openai/mock"]},
    }
    data.update(overrides)
    return data


def test_example_config_files_are_valid() -> None:
    example = load_config_file(REPO_ROOT / "config" / "example.json")
    assert [r.name for r in example.routes] == ["openai", "ollama"]
    assert example.routes[0].prefix == "openai/"
    assert example.routes[0].targets[0].api_key_env == "OPENAI_API_KEY"
    assert example.routes[1].prefix == "ollama/"
    assert example.models.mode == "passthrough"
    assert example.host == "127.0.0.1"
    assert example.port == 8080
    assert example.timeout_graceful_shutdown == 45
    assert {h.name for h in example.hooks} == {"secret-redaction", "telemetry"}
    assert example.forwarded_allow_ips == "127.0.0.1,::1"

    demo = load_config_file(REPO_ROOT / "config" / "mock-demo.json")
    assert [r.name for r in demo.routes] == ["openai", "ollama"]
    assert all(t.base_url.startswith("http://127.0.0.1:") for r in demo.routes for t in r.targets)
    assert demo.models.mode == "synthesize"
    assert demo.models.models == ("openai/mock-chat", "ollama/mock-chat")
    assert all(t.api_key_env is None for r in demo.routes for t in r.targets)


def test_example_config_contains_no_real_secret_values() -> None:
    text = (REPO_ROOT / "config" / "example.json").read_text(encoding="utf-8")
    assert "sk-" not in text
    assert "OPENAI_API_KEY" in text
    demo_text = (REPO_ROOT / "config" / "mock-demo.json").read_text(encoding="utf-8")
    assert "sk-" not in demo_text


def test_defaults_are_applied() -> None:
    config = parse_config(
        {"routes": [route("openai", "openai/", [target("http://127.0.0.1:9/v1")])]}
    )
    assert config.host == "127.0.0.1"
    assert config.port == 8080
    assert config.timeouts.connect == 5.0
    assert config.timeouts.write == 10.0
    assert config.timeouts.pool == 5.0
    assert config.timeouts.read == 120.0
    assert config.upstream_max_connections == 500
    assert config.upstream_max_keepalive_connections == 20
    assert config.telemetry_queue_maxsize == 128
    assert config.forwarded_allow_ips == "127.0.0.1,::1"
    assert config.timeout_graceful_shutdown == 45
    assert config.timeout_lame_duck == 0
    assert config.allow_unauthenticated_non_loopback is False
    assert config.models.mode == "synthesize"
    assert config.log_level == "info"
    assert config.access_log is False


def test_trailing_slash_stripped_from_base_url() -> None:
    config = parse_config(
        minimal_data(routes=[route("a", "a/", [target("http://127.0.0.1:9/v1/")])])
    )
    assert config.routes[0].targets[0].base_url == "http://127.0.0.1:9/v1"


def test_full_config_roundtrip() -> None:
    data = minimal_data(
        host="::1",
        port=9090,
        upstream={
            "max_connections": 50,
            "max_keepalive_connections": 5,
            "timeout": {"connect": 1, "write": 2, "pool": 3, "read": 4},
        },
        telemetry={"queue_maxsize": 7},
        forwarded_allow_ips="127.0.0.1, 10.0.0.0/8",
        timeout_graceful_shutdown=30,
        timeout_lame_duck=2,
        allow_unauthenticated_non_loopback=True,
        log_level="DEBUG",
        access_log=True,
        hooks=[
            redaction_hook(holdback_window=32, max_pending_chars=128),
            telemetry_hook(max_events=5),
        ],
        models={"mode": "synthesize", "models": ["a", "b"]},
    )
    data["routes"][0]["hooks"] = ["secret-redaction", "telemetry"]
    config = parse_config(data)
    assert config.host == "::1"
    assert config.port == 9090
    assert config.upstream_max_connections == 50
    assert config.upstream_max_keepalive_connections == 5
    assert config.timeouts.connect == 1.0
    assert config.timeouts.read == 4.0
    assert config.telemetry_queue_maxsize == 7
    assert config.forwarded_allow_ips == "127.0.0.1,10.0.0.0/8"
    assert config.timeout_graceful_shutdown == 30
    assert config.timeout_lame_duck == 2
    assert config.allow_unauthenticated_non_loopback is True
    assert config.log_level == "debug"
    assert config.access_log is True
    assert config.routes[0].hooks == ("secret-redaction", "telemetry")
    assert config.hooks[0].holdback_window == 32
    assert config.hooks[0].max_pending_chars == 128
    assert config.hooks[1].max_events == 5


@pytest.mark.parametrize(
    ("mutate", "match"),
    [
        (lambda d: d.update(unknown=1), "unknown key"),
        (lambda d: d.pop("routes"), "missing required key"),
        (lambda d: d.update(routes=[]), "non-empty list"),
        (lambda d: d.update(routes="x"), "non-empty list"),
        (
            lambda d: d["routes"].append(route("openai", "other/", [target("http://127.0.0.1:9")])),
            "duplicate",
        ),
        (
            lambda d: d["routes"].append(route("other", "openai/", [target("http://127.0.0.1:9")])),
            "duplicate prefix",
        ),
        (
            lambda d: d["routes"][0].update(targets=[target("http://127.0.0.1:9")] * 4),
            "at most 3 targets",
        ),
        (lambda d: d["routes"][0].update(targets=[]), "non-empty list"),
        (lambda d: d["routes"][0].update(prefix=""), "non-empty string"),
        (lambda d: d["routes"][0].update(name=""), "non-empty string"),
        (lambda d: d["routes"][0].update(strip_prefix="yes"), "boolean"),
        (lambda d: d["routes"][0].update(hooks=["missing"]), "unknown hook"),
        (lambda d: d["routes"][0].update(hooks="secret"), "list of hook names"),
        (
            lambda d: d["routes"][0].update(targets=[{"base_url": "ftp://example.com/v1"}]),
            "scheme must be http or https",
        ),
        (
            lambda d: d["routes"][0].update(
                targets=[{"base_url": "https://user:pass@example.com/v1"}]
            ),
            "embedded credentials",
        ),
        (
            lambda d: d["routes"][0].update(targets=[{"base_url": "http://example.com/v1?x=1"}]),
            "query string or fragment",
        ),
        (
            lambda d: d["routes"][0].update(targets=[{"base_url": "http://example.com/v1#frag"}]),
            "query string or fragment",
        ),
        (
            lambda d: d["routes"][0].update(
                targets=[{"base_url": "http://127.0.0.1:9/v1", "api_key_env": "bad name"}]
            ),
            "environment variable name",
        ),
        (lambda d: d["routes"][0]["targets"][0].update(extra=1), "unknown key"),
        (lambda d: d["routes"][0].update(extra=1), "unknown key"),
        (
            lambda d: d.update(
                hooks=[redaction_hook()],
                routes=[route("a", "a/", [target("http://127.0.0.1:9")], hooks=["missing"])],
            ),
            "unknown hook",
        ),
        (
            lambda d: d.update(hooks=[redaction_hook("x"), redaction_hook("x")]),
            "duplicate or empty hook name",
        ),
        (lambda d: d.update(hooks=[{"name": "x", "type": "nope"}]), "unknown hook type"),
        (
            lambda d: d.update(
                hooks=[{"name": "x", "type": "secret-redaction", "holdback_window": 0}]
            ),
            "holdback_window",
        ),
        (
            lambda d: d.update(hooks=[{"name": "x", "type": "secret-redaction", "pattern": "["}]),
            "invalid regular expression",
        ),
        (
            lambda d: d.update(hooks=[{"name": "x", "type": "secret-redaction", "pattern": ".*"}]),
            "must not match the empty string",
        ),
        (
            lambda d: d.update(hooks=[{"name": "x", "type": "secret-redaction", "pattern": "a*"}]),
            "must not match the empty string",
        ),
        (
            lambda d: d.update(
                hooks=[{"name": "x", "type": "secret-redaction", "max_pending_chars": 0}]
            ),
            "max_pending_chars",
        ),
        (
            lambda d: d.update(
                hooks=[{"name": "x", "type": "secret-redaction", "max_pending_chars": True}]
            ),
            "integer",
        ),
        (
            lambda d: d.update(hooks=[{"name": "x", "type": "secret-redaction", "max_events": 1}]),
            "unknown key",
        ),
        (
            lambda d: d.update(hooks=[{"name": "x", "type": "telemetry", "holdback_window": 4}]),
            "unknown key",
        ),
        (
            lambda d: d.update(hooks=[{"name": "x", "type": "telemetry", "max_events": 0}]),
            "max_events",
        ),
        (lambda d: d.update(forwarded_allow_ips="*"), "wildcard"),
        (lambda d: d.update(forwarded_allow_ips="127.0.0.1,not-an-ip"), "invalid IP or CIDR"),
        (lambda d: d.update(forwarded_allow_ips=""), "non-empty string"),
        (lambda d: d.update(port=0), "between 1 and 65535"),
        (lambda d: d.update(port=70000), "between 1 and 65535"),
        (lambda d: d.update(port=True), "integer"),
        (lambda d: d.update(host=""), "non-empty string"),
        (lambda d: d.update(upstream={"timeout": {"connect": 0}}), "positive number"),
        (lambda d: d.update(upstream={"timeout": {"connect": "5"}}), "positive number"),
        (lambda d: d.update(upstream={"max_connections": 0}), ">= 1"),
        (lambda d: d.update(upstream={"max_keepalive_connections": -1}), ">= 0"),
        (lambda d: d.update(upstream={"timeout": {"bad": 1}}), "unknown key"),
        (lambda d: d.update(upstream={"bad": 1}), "unknown key"),
        (lambda d: d.update(telemetry={"queue_maxsize": 0}), ">= 1"),
        (lambda d: d.update(telemetry={"bad": 1}), "unknown key"),
        (lambda d: d.update(timeout_graceful_shutdown=-1), ">= 0"),
        (lambda d: d.update(timeout_lame_duck=-1), ">= 0"),
        (lambda d: d.update(timeout_graceful_shutdown="45"), "integer"),
        (lambda d: d.update(allow_unauthenticated_non_loopback="yes"), "boolean"),
        (lambda d: d.update(log_level="verbose"), "log_level"),
        (lambda d: d.update(access_log="no"), "boolean"),
        (
            lambda d: d.update(models={"mode": "passthrough", "route": "missing"}),
            "must name a configured route",
        ),
        (lambda d: d.update(models={"mode": "passthrough"}), "missing required key"),
        (lambda d: d.update(models={"mode": "other"}), "expected 'passthrough' or 'synthesize'"),
        (lambda d: d.update(models={"mode": "synthesize", "models": [""]}), "non-empty string"),
        (lambda d: d.update(models={"mode": "synthesize", "models": "x"}), "list of model ids"),
    ],
)
def test_invalid_configs_raise_config_error(mutate: Any, match: str) -> None:
    data = minimal_data()
    mutate(data)
    with pytest.raises(ConfigError, match=match):
        parse_config(data)


def test_validate_config_rejects_empty_matching_pattern_and_pending_limit() -> None:
    config = parse_config(
        minimal_data(hooks=[redaction_hook(pattern="sk-[0-9]+", max_pending_chars=64)])
    )
    bad_pattern = dataclasses.replace(config.hooks[0], pattern=".*")
    with pytest.raises(ConfigError, match="must not match the empty string"):
        validate_config(dataclasses.replace(config, hooks=(bad_pattern,)))
    bad_pending = dataclasses.replace(config.hooks[0], max_pending_chars=0)
    with pytest.raises(ConfigError, match="max_pending_chars"):
        validate_config(dataclasses.replace(config, hooks=(bad_pending,)))


@pytest.mark.parametrize("pattern", [".*", "a*"])
def test_cli_rejects_empty_matching_redaction_patterns(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    pattern: str,
) -> None:
    config_path = tmp_path / "gateway.json"
    data = minimal_data(
        hooks=[redaction_hook(pattern=pattern)],
        routes=[
            route(
                "openai",
                "openai/",
                [target("http://127.0.0.1:9/v1")],
                hooks=["secret-redaction"],
            )
        ],
    )
    config_path.write_text(json.dumps(data), encoding="utf-8")
    with pytest.raises(ConfigError, match="must not match the empty string"):
        load_config_file(config_path)
    for command in ("validate-config", "serve"):
        assert main([command, "--config", str(config_path)], env={}) == 2
        captured = capsys.readouterr()
        assert captured.out == ""
        err = captured.err
        assert "hooks[0].pattern" in err
        assert "must not match the empty string" in err
        assert "Traceback" not in err


def test_models_passthrough_route_validated() -> None:
    config = parse_config(minimal_data(models={"mode": "passthrough", "route": "openai"}))
    assert config.models.mode == "passthrough"
    assert config.models.route == "openai"


def test_load_config_file_errors(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="cannot read config file"):
        load_config_file(tmp_path / "missing.json")
    bad = tmp_path / "bad.json"
    bad.write_text("{not json", encoding="utf-8")
    with pytest.raises(ConfigError, match="not valid JSON"):
        load_config_file(bad)
    not_object = tmp_path / "array.json"
    not_object.write_text("[]", encoding="utf-8")
    with pytest.raises(ConfigError, match="expected an object"):
        load_config_file(not_object)


def test_resolve_config_cli_env_precedence(tmp_path: Path) -> None:
    config_path = tmp_path / "gateway.json"
    config_path.write_text(
        json.dumps(minimal_data(host="127.0.0.1", port=8100, log_level="warning")),
        encoding="utf-8",
    )
    env = {
        "KOALITY_GATEWAY_CONFIG": str(config_path),
        "KOALITY_GATEWAY_PORT": "8200",
        "KOALITY_GATEWAY_HOST": "0.0.0.0",
        "KOALITY_GATEWAY_ALLOW_UNAUTHENTICATED_NON_LOOPBACK": "1",
        "KOALITY_GATEWAY_TIMEOUT_GRACEFUL_SHUTDOWN": "20",
        "KOALITY_GATEWAY_TIMEOUT_LAME_DUCK": "3",
        "KOALITY_GATEWAY_FORWARDED_ALLOW_IPS": "127.0.0.1",
        "KOALITY_GATEWAY_LOG_LEVEL": "info",
    }
    from_env = resolve_config(None, env=env)
    assert from_env.port == 8200
    assert from_env.host == "0.0.0.0"
    assert from_env.allow_unauthenticated_non_loopback is True
    assert from_env.timeout_graceful_shutdown == 20
    assert from_env.timeout_lame_duck == 3
    assert from_env.forwarded_allow_ips == "127.0.0.1"
    assert from_env.log_level == "info"

    from_cli = resolve_config(
        str(config_path),
        cli_overrides={
            "host": "::1",
            "port": 8300,
            "allow_unauthenticated_non_loopback": None,
            "timeout_graceful_shutdown": 15,
        },
        env=env,
    )
    assert from_cli.host == "::1"
    assert from_cli.port == 8300
    assert from_cli.allow_unauthenticated_non_loopback is True  # env wins over file
    assert from_cli.timeout_graceful_shutdown == 15  # CLI wins over env


def test_resolve_config_errors(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="no config file specified"):
        resolve_config(None, env={})
    config_path = tmp_path / "gateway.json"
    config_path.write_text(json.dumps(minimal_data()), encoding="utf-8")
    with pytest.raises(ConfigError, match="KOALITY_GATEWAY_PORT"):
        resolve_config(str(config_path), env={"KOALITY_GATEWAY_PORT": "not-int"})
    with pytest.raises(ConfigError, match="KOALITY_GATEWAY_ALLOW_UNAUTHENTICATED"):
        resolve_config(
            str(config_path),
            env={"KOALITY_GATEWAY_ALLOW_UNAUTHENTICATED_NON_LOOPBACK": "maybe"},
        )
    with pytest.raises(ConfigError, match="KOALITY_GATEWAY_FORWARDED_ALLOW_IPS"):
        resolve_config(str(config_path), env={"KOALITY_GATEWAY_FORWARDED_ALLOW_IPS": "*"})
    with pytest.raises(ConfigError, match="KOALITY_GATEWAY_LOG_LEVEL"):
        resolve_config(str(config_path), env={"KOALITY_GATEWAY_LOG_LEVEL": "verbose"})


@pytest.mark.parametrize("host", ["127.0.0.1", "127.0.0.2", "::1", "[::1]", "localhost"])
def test_loopback_hosts_detected(host: str) -> None:
    assert is_loopback_host(host) is True


@pytest.mark.parametrize("host", ["0.0.0.0", "::", "192.168.1.5", "example.com", "", "999.1.1.1"])
def test_non_loopback_hosts_detected(host: str) -> None:
    assert is_loopback_host(host) is False


def test_bind_policy_refuses_non_loopback_without_opt_in() -> None:
    base = make_config([route("openai", "openai/", [target("http://127.0.0.1:9/v1")])])
    assert is_loopback_host(base.host)
    validate_bind(base)
    exposed = dataclasses.replace(base, host="0.0.0.0")
    with pytest.raises(ConfigError, match="refusing to bind non-loopback"):
        validate_bind(exposed)
    with pytest.raises(ConfigError, match="refusing to bind non-loopback"):
        prepare_server(exposed)
    allowed = dataclasses.replace(exposed, allow_unauthenticated_non_loopback=True)
    validate_bind(allowed)


def test_prepare_server_warns_on_opt_in_non_loopback(
    caplog: pytest.LogCaptureFixture,
) -> None:
    config = make_config(
        [route("openai", "openai/", [target("http://127.0.0.1:9/v1")])],
        host="0.0.0.0",
        allow_unauthenticated_non_loopback=True,
    )
    with caplog.at_level(logging.WARNING, logger="koality_gateway.server"):
        app, server = prepare_server(config)
    assert app.state.ready is False
    assert server.config.host == "0.0.0.0"
    assert "non-loopback" in caplog.text
    assert "POC warning" in caplog.text


def test_loop_and_uvicorn_config_are_explicit() -> None:
    loop = select_loop()
    if __import__("sys").platform.startswith("win"):
        assert loop == "asyncio"
    else:
        assert loop in {"asyncio", "uvloop"}
    config = make_config(
        [route("openai", "openai/", [target("http://127.0.0.1:9/v1")])],
        forwarded_allow_ips="127.0.0.1",
        timeout_graceful_shutdown=45,
        timeout_lame_duck=5,
    )
    app, server = prepare_server(config)
    uvicorn_config = build_uvicorn_config(app, config)
    for built in (server.config, uvicorn_config):
        assert built.http == "h11"
        assert built.loop == loop
        assert built.loop != "auto"
        assert built.ws == "none"
        assert built.lifespan == "on"
        assert built.proxy_headers is True
        assert built.forwarded_allow_ips == "127.0.0.1"
        assert built.timeout_graceful_shutdown == 45
        assert built.timeout_lame_duck == 5
        assert built.access_log is False


def test_cli_validate_config_and_error_paths(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    config_path = tmp_path / "gateway.json"
    config_path.write_text(json.dumps(minimal_data()), encoding="utf-8")
    assert main(["validate-config", "--config", str(config_path)], env={}) == 0
    assert "config ok: 1 route(s)" in capsys.readouterr().out

    assert main(["validate-config"], env={}) == 2
    assert "no config file specified" in capsys.readouterr().err

    assert main(["validate-config", "--config", str(config_path), "--port", "0"], env={}) == 2
    assert "port" in capsys.readouterr().err

    # Non-loopback bind is refused by `serve` before any server starts.
    assert (
        main(
            ["serve", "--config", str(config_path), "--host", "0.0.0.0"],
            env={},
        )
        == 2
    )
    assert "refusing to bind non-loopback" in capsys.readouterr().err

    assert (
        main(
            ["validate-config", "--config", str(config_path), "--host", "0.0.0.0"],
            env={},
        )
        == 2
    )
    assert "refusing to bind non-loopback" in capsys.readouterr().err

    assert (
        main(
            ["serve", "--config", str(config_path), "--forwarded-allow-ips", "*"],
            env={},
        )
        == 2
    )
    assert "wildcard" in capsys.readouterr().err


def test_cli_resolve_config_flags_and_env() -> None:
    parser = build_parser()
    args = parser.parse_args(
        [
            "serve",
            "--config",
            str(REPO_ROOT / "config" / "mock-demo.json"),
            "--port",
            "9000",
            "--timeout-graceful-shutdown",
            "12",
            "--timeout-lame-duck",
            "2",
            "--forwarded-allow-ips",
            "127.0.0.1",
            "--allow-unauthenticated-non-loopback",
            "--host",
            "0.0.0.0",
        ]
    )
    config = resolve_cli_config(args, env={})
    assert config.host == "0.0.0.0"
    assert config.port == 9000
    assert config.timeout_graceful_shutdown == 12
    assert config.timeout_lame_duck == 2
    assert config.forwarded_allow_ips == "127.0.0.1"
    assert config.allow_unauthenticated_non_loopback is True
    # Opt-in permits preparation; warning only, no exception.
    app, server = prepare_server(config)
    assert isinstance(app.state.gateway.config, GatewayConfig)
    assert server.config.host == "0.0.0.0"
