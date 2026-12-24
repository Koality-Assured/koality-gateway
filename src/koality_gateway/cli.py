"""Command-line entrypoint for the POC gateway."""

from __future__ import annotations

import argparse
import os
import sys
from collections.abc import Mapping, Sequence
from typing import Any

from .config import ConfigError, GatewayConfig, resolve_config, validate_bind
from .server import prepare_server


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="koality-gateway",
        description="Clean-room Python AI inference gateway (POC).",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    def add_common_options(command: argparse.ArgumentParser) -> None:
        command.add_argument(
            "--config",
            default=None,
            help="Path to JSON config file (default: KOALITY_GATEWAY_CONFIG).",
        )
        command.add_argument("--host", default=None, help="Bind address (default from config).")
        command.add_argument("--port", type=int, default=None, help="Bind port.")
        command.add_argument(
            "--timeout-graceful-shutdown",
            type=int,
            default=None,
            help="Seconds in-flight requests may finish after shutdown begins.",
        )
        command.add_argument(
            "--timeout-lame-duck",
            type=int,
            default=None,
            help="Seconds Uvicorn keeps serving while readiness is false.",
        )
        command.add_argument(
            "--forwarded-allow-ips",
            default=None,
            help="Comma-separated IPs/CIDRs trusted for proxy headers; '*' is refused.",
        )
        command.add_argument(
            "--allow-unauthenticated-non-loopback",
            action="store_true",
            default=None,
            help="POC-only opt-in: allow binding without auth to a non-loopback address.",
        )
        command.add_argument(
            "--log-level",
            default=None,
            help="critical, error, warning, info, debug, or trace.",
        )

    serve = subparsers.add_parser("serve", help="Run the gateway.")
    add_common_options(serve)
    validate = subparsers.add_parser(
        "validate-config",
        help="Validate configuration and print a summary.",
    )
    add_common_options(validate)
    return parser


def cli_overrides_from_args(args: argparse.Namespace) -> dict[str, Any]:
    return {
        "host": args.host,
        "port": args.port,
        "timeout_graceful_shutdown": args.timeout_graceful_shutdown,
        "timeout_lame_duck": args.timeout_lame_duck,
        "forwarded_allow_ips": args.forwarded_allow_ips,
        "allow_unauthenticated_non_loopback": args.allow_unauthenticated_non_loopback,
        "log_level": args.log_level,
    }


def resolve_cli_config(
    args: argparse.Namespace,
    env: Mapping[str, str] | None = None,
) -> GatewayConfig:
    return resolve_config(
        args.config,
        cli_overrides=cli_overrides_from_args(args),
        env=env,
    )


def main(argv: Sequence[str] | None = None, env: Mapping[str, str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    environment = os.environ if env is None else env
    try:
        config = resolve_cli_config(args, environment)
        if args.command == "validate-config":
            validate_bind(config)
            print(
                f"config ok: {len(config.routes)} route(s), "
                f"{len(config.hooks)} hook(s), "
                f"bind {config.host}:{config.port}"
            )
            return 0
        if args.command == "serve":
            validate_bind(config)
            _app, server = prepare_server(config)
            server.run()
            return 0
    except ConfigError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    return 2
