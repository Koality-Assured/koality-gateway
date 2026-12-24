# koality-gateway

![koality-gateway](assets/banner.svg)

[![CI](https://github.com/Koality-Assured/koality-gateway/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Koality-Assured/koality-gateway/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Python 3.13+](https://img.shields.io/badge/python-3.13%2B-blue.svg)](pyproject.toml)

A clean-room Python AI inference gateway: a pure-ASGI FastAPI/Starlette proxy in
front of OpenAI-compatible upstreams, with deterministic model-prefix routing,
pre-stream failover, RFC 9110 header sanitization, raw SSE passthrough, and an
in-process hook pipeline for mid-stream response transforms such as split-token
secret redaction.

This repository currently contains the **proof of concept**: Slice 0, a minimal
Slice 1, and a minimal in-process hook pipeline. See
[docs/vertical-slices.md](docs/vertical-slices.md) for the slice plan and
current acceptance status.

## Quickstart

Requirements: [uv](https://docs.astral.sh/uv/) and Python 3.13+ (uv resolves and
runs Python 3.13 automatically). System Python 3.12 or older is not supported by
the project floor; use `uv run`.

```bash
uv sync --frozen
```

### Local demo with mock upstreams

The demo config routes `openai/...` and `ollama/...` model names to local mock
servers and enables split-token redaction on the `openai/` route.

Terminal 1:

```bash
uv run python scripts/mock_upstream.py
```

Terminal 2:

```bash
uv run koality-gateway serve --config config/mock-demo.json
```

Terminal 3:

```bash
curl -s http://127.0.0.1:8080/v1/models

curl -sN http://127.0.0.1:8080/v1/chat/completions \
  -H "content-type: application/json" \
  -d '{"model":"openai/mock-chat","stream":true,"messages":[{"role":"user","content":"hello"}]}'
```

The `openai/mock-chat` stream contains an obviously fake canary
(`sk-demo-not-a-real-secret-0000`) split across SSE deltas. The gateway's
`secret-redaction` hook returns `[REDACTED]` in its place. The `ollama/` route
has no chunk hook and proxies bytes unmodified on the fast path.

### Real upstreams

Copy [config/example.json](config/example.json) and set the environment variables
named by the config (for example `OPENAI_API_KEY`) in the environment that runs
the gateway:

```bash
export OPENAI_API_KEY="your-key-here"
uv run koality-gateway serve --config config/example.json
uv run koality-gateway validate-config --config config/example.json
```

`config/example.json` routes `openai/` to `https://api.openai.com/v1` with the
`openai/` prefix stripped before forwarding, and `ollama/` to a local Ollama
server at `http://127.0.0.1:11434/v1`. `GET /v1/models` is passed through to the
`openai` route.

PowerShell note: use `curl.exe` explicitly if your shell aliases `curl`.

## Configuration

Configuration is a JSON file loaded by `serve --config PATH` or
`KOALITY_GATEWAY_CONFIG`. CLI flags override environment variables, which
override file values. For example:

| Setting | CLI flag | Environment variable |
| --- | --- | --- |
| Config path | `--config` | `KOALITY_GATEWAY_CONFIG` |
| Bind host / port | `--host`, `--port` | `KOALITY_GATEWAY_HOST`, `KOALITY_GATEWAY_PORT` |
| Graceful drain window | `--timeout-graceful-shutdown` | `KOALITY_GATEWAY_TIMEOUT_GRACEFUL_SHUTDOWN` |
| Lame-duck window | `--timeout-lame-duck` | `KOALITY_GATEWAY_TIMEOUT_LAME_DUCK` |
| Trusted proxy IPs | `--forwarded-allow-ips` | `KOALITY_GATEWAY_FORWARDED_ALLOW_IPS` |
| Non-loopback POC opt-in | `--allow-unauthenticated-non-loopback` | `KOALITY_GATEWAY_ALLOW_UNAUTHENTICATED_NON_LOOPBACK` |
| Uvicorn log level | `--log-level` | `KOALITY_GATEWAY_LOG_LEVEL` |

Schema summary (full example in [config/example.json](config/example.json)):

- `routes[]`: `name`, `prefix`, `strip_prefix` (default `true`), `hooks[]`, and
  `targets[]` (1 to 3 targets, ordered for pre-stream failover). Each target has
  `base_url` and optional `api_key_env` (an environment variable **name**, never
  a secret value).
- `hooks[]`: in-process hooks by `name` and `type`. Supported types are
  `secret-redaction` (`holdback_window` default 64, `max_pending_chars` default
  4096, `pattern`, `replacement`) and `telemetry` (`max_events`). Redaction
  patterns must not match the empty string; config validation rejects invalid
  or empty-matching patterns and non-positive limits before startup.
- `models`: `{"mode": "passthrough", "route": "openai"}` or
  `{"mode": "synthesize", "models": ["openai/mock-chat"]}`.
- `upstream`: `max_connections`, `max_keepalive_connections`, and `timeout`
  components (`connect`, `write`, `pool`, `read`).
- `telemetry.queue_maxsize`: bounded queue capacity for `on_telemetry`.
- `forwarded_allow_ips` (never `*`), `timeout_graceful_shutdown` (default 45),
  `timeout_lame_duck` (default 0), `log_level`, `access_log`.
- `host` defaults to `127.0.0.1`. A non-loopback bind is refused unless the
  explicit POC opt-in flag or environment variable is set.

Unknown keys are rejected at load time, and model/route/hook references are
validated before the server starts.

## Architecture

```mermaid
flowchart LR
    C["Client"] --> S["GatewayServer (uvicorn, http=h11)"]
    S --> A["FastAPI app (pure ASGI, no BaseHTTPMiddleware)"]
    A --> P["/livez and /readyz"]
    A --> M["/v1/models: passthrough or synthesized list"]
    A --> CH["/v1/chat/completions"]

    subgraph Pipe["Request pipeline (chat completions)"]
        direction TB
        R["Parse JSON for model and stream only"] --> RT["Longest-prefix route selection"]
        RT --> H1["on_request_headers, on_request_body, on_route_select"]
        H1 --> HS["Hop-by-hop and inbound credential strip"]
        HS --> AU["Inject target credential from env at outbound boundary"]
        AU --> FO["Ordered targets: failover on 429, 5xx, timeout, connect error"]
    end

    CH --> R
    FO --> HC["Shared httpx2.AsyncClient (lifespan scoped)"]
    HC --> U["Upstream APIs"]

    HC -->|"no on_response_chunk hook: fast path"| RAW["aiter_bytes() raw passthrough"]
    HC -->|"chunk hook active: hook path"| SP["WHATWG SSEParser"] --> HP["StreamHookProcessor"] --> ENC["SSE encode"]
    RAW --> C
    ENC --> C

    subgraph Hook["In-process hooks"]
        direction TB
        RD["secret-redaction (split-token, holdback window, fail_closed)"]
        TL["telemetry (bounded asyncio.Queue, fail_open)"]
    end

    H1 -.-> Hook
    HP -.-> Hook
    ENC -.-> TQ["TelemetryQueue worker"] -.-> Hook

    S -->|"handle_exit flips ready=false before draining"| P
```

Key properties:

- One shared `httpx2.AsyncClient` per worker is created in FastAPI lifespan with
  explicit `Limits`, component `Timeout`, `follow_redirects=False`, `http2=False`,
  and `trust_env=False`, then closed at lifespan shutdown.
- No `BaseHTTPMiddleware` exists in the source tree; an AST test enforces this.
- SSE bytes are passed through unmodified when no `on_response_chunk` hook
  applies to the route.
- When a chunk hook is active, a WHATWG-compliant incremental parser handles
  UTF-8 splits, a single leading BOM, CRLF/CR/LF including a CR/LF split across
  chunks, comments, multi-line `data:`, and discarded incomplete trailing
  events at EOF.
- `SIGTERM` flips `/readyz` to 503 immediately via `GatewayServer.handle_exit()`
  while `/livez` stays 200 and in-flight streams finish within the graceful
  shutdown window. Uvicorn's lifespan shutdown runs only after draining.
- Client disconnect cancels the upstream request promptly and always closes the
  upstream response inside a shielded cancel scope.

More detail: [docs/architecture.md](docs/architecture.md).

## POC scope

Implemented:

- Slice 0: pure-ASGI app factory, lifespan client lifecycle, `/livez` and
  `/readyz`, custom Uvicorn server with readiness drain, explicit `h11`/loop
  configuration, platform-aware loop selection (`asyncio` on Windows, `uvloop`
  on Linux when installed), CLI entrypoint, `python -m koality_gateway`,
  multi-stage hardened container image, compose file, and CI.
- Minimal Slice 1: `GET /v1/models` passthrough or synthesized list,
  `POST /v1/chat/completions` passthrough, longest-prefix static routing,
  prefix strip, pre-stream failover across up to 3 targets (429, 5xx, timeout,
  connect error), immediate return of non-retryable 4xx, no retry after the
  first downstream byte, header sanitization, outbound credential injection,
  client disconnect cancellation, and raw SSE passthrough.
- Minimal in-process hook pipeline: all 7 phase names, hook metadata and
  failure policies, fast-path bypass, SSE parser, reference `secret-redaction`
  hook with sliding holdback window, exact mid-stream fail-closed error frame,
  and bounded fail-open telemetry queue with drop counter.

Deferred to later slices (not in this POC):

- Slice 2: `/v1/responses`, `/anthropic/v1/messages`, Anthropic and Gemini
  adapters, canonical IR, reasoning/tool signature parity, usage normalization.
- Slice 3: virtual keys, secret backends, RPM/TPM/USD limits, SSRF egress guard,
  model allowlists.
- Slice 4 (remainder): PII scanner integration, Headroom compression bridge,
  Anthropic cache-prefix hashing, thread-pool offload.
- Slice 5: external UDS/HTTP hooks, circuit breakers, sidecar packaging,
  `winloop`.
- Per-upstream circuit breakers (from the earlier Slice 1 sketch).

## Security posture

- **No client authentication in the POC.** The server binds `127.0.0.1` by
  default and refuses non-loopback binds unless
  `--allow-unauthenticated-non-loopback` (or the matching environment variable)
  is explicitly set. The flag is intended for a container whose published port
  is mapped to loopback only (`compose.yaml` publishes `127.0.0.1:8080:8080`).
  Do not expose this POC to an untrusted network.
- **No plaintext upstream secrets in config.** Targets reference environment
  variable names (`api_key_env`); credentials are resolved at the outbound
  boundary and injected only after header sanitization and request hooks. A
  missing credential returns a 503 JSON error without contacting the upstream.
- **Header sanitization.** Fixed hop-by-hop headers and every field listed in
  all `Connection` headers are removed case-insensitively, then inbound
  `authorization`, `x-api-key`, and `x-goog-api-key` are removed. Upstream
  response headers are sanitized the same way; framing headers are dropped so
  the gateway re-frames responses. Repeated response fields such as multiple
  `Set-Cookie` headers are preserved as separate raw header pairs.
- **Hook boundary.** Header phases pass defensive copies to hooks. Read-only
  hooks cannot mutate headers in place and their return values are ignored;
  only mutating hooks' returned replacement lists are applied.
- **Transport defaults.** Redirects disabled, HTTP/2 disabled, ambient proxy
  environment variables ignored (`trust_env=False`), outbound
  `accept-encoding: identity` so passthrough bytes are not silently decoded,
  explicit `forwarded_allow_ips` (wildcard rejected).
- **Hook failure policy.** Fail-closed request/response-header hook failures
  return a JSON 500 before streaming starts. A fail-closed chunk hook failure
  after streaming starts emits exactly one
  `data: {"error":{"message":"response hook failed","type":"gateway_hook_error","code":"hook_failed"}}\n\n`
  frame with no `[DONE]` and no named event, then closes the upstream response.
  Telemetry hooks are fail-open and isolated behind a bounded queue.
- **Logging.** Hook exceptions log the hook name, phase, and exception type
  only; payloads and credential values are not logged. Access logging is off by
  default in the example configs.
- **Container hardening.** Multi-stage image runs as UID/GID `10001:2000` with
  an exec-form entrypoint and no `uv` or dev dependencies in the runtime stage.
  `compose.yaml` uses a read-only root filesystem, `tmpfs` at `/tmp` with
  `noexec,nosuid`, `cap_drop: ALL`, `no-new-privileges:true`, and a loopback
  host port mapping.
- Redaction is a reference POC hook: `holdback_window` holds back trailing text,
  and `max_pending_chars` (default 4096, per choice index) bounds retained
  pending text. A continuing match that would exceed the bound fails closed with
  the canonical mid-stream error frame, no `[DONE]`, and closes the upstream,
  even with a tiny holdback window. The built-in pattern targets `sk-...` tokens
  in OpenAI chat completion `delta.content` text. Chunk hooks (including
  redaction) apply only to streaming SSE responses; non-streaming responses and
  non-SSE bodies are forwarded without chunk-hook inspection in this POC.

## Testing

```bash
uv sync --frozen
uv run ruff check
uv run pytest
```

The suite uses real loopback Uvicorn mock upstreams and gateway servers for
integration behavior, plus unit tests for the SSE parser, header sanitizer,
hook dispatcher, redaction holdback logic, telemetry queue, config, and CLI.

Coverage highlights:

- Lifespan single client creation/close, `/livez` and `/readyz`, AST scan for
  zero `BaseHTTPMiddleware`, simulated `handle_exit` drain with in-flight SSE,
  and a real POSIX `SIGTERM` subprocess drain test (skipped on Windows).
- Longest-prefix routing, unmatched model 404, model prefix stripping, exact
  byte forwarding when no rewrite is needed, models passthrough and
  synthesized shape.
- Header sanitization including `Connection: Authorization` and
  `Connection: X-Api-Key` smuggling, outbound credential injection, missing
  credential handling, repeated response header preservation (multiple
  `Set-Cookie` on streaming and non-streaming responses), and read-only header
  hook isolation.
- Failover on 429, 503, timeout before response headers, and connection
  refused; 400/401 no failover; no retry after the first downstream SSE byte.
- Byte-identical raw SSE passthrough across BOM, CRLF/CR/LF, split UTF-8, and
  comments; fast-path test asserting the SSE parser is never instantiated.
- WHATWG parser edge cases, split-token canary redaction across three deltas,
  multiple choice indexes, EOF flush, fail-closed pre-response and mid-stream
  framing, bounded redaction pending-buffer overflow, empty-matching pattern
  rejection, fail-open behavior, and bounded non-blocking telemetry overflow.
- Static checks for Dockerfile, compose hardening, and CI workflow.

Container build and hardened container smoke checks run in CI on Ubuntu; Docker
is not required on the local workstation test host. See
[docs/vertical-slices.md](docs/vertical-slices.md) for what remains unverified
locally.

## Repository layout

- `src/koality_gateway/`: application, routing, headers, SSE, hooks, config,
  server, CLI.
- `config/`: example and mock-demo JSON configs.
- `scripts/mock_upstream.py`: local demo upstream servers.
- `tests/`: unit, integration, drain, and static container tests.
- `docs/`: vertical slice plan/status and architecture notes.
- `Dockerfile`, `compose.yaml`, `.github/workflows/ci.yml`: container and CI.

`AGENTS.md` records invariants and commands for future contributors and coding
agents. Licensed under [MIT](LICENSE).
