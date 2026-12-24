# Architecture (POC)

This note describes the implemented Slice 0 + minimal Slice 1 + minimal
in-process hook pipeline and points at the code and tests that enforce each
behavior. The vertical slice plan and acceptance status live in
[vertical-slices.md](vertical-slices.md).

## Module map

| Module | Responsibility |
| --- | --- |
| `src/koality_gateway/app.py` | FastAPI app factory, lifespan-managed client, probes, `/v1/models`, `/v1/chat/completions`, failover loop, streaming generators, telemetry emission. |
| `src/koality_gateway/config.py` | JSON config parsing, strict key/type validation, CLI/env override resolution, bind policy. |
| `src/koality_gateway/server.py` | `GatewayServer` Uvicorn subclass (`handle_exit` readiness flip), explicit `uvicorn.Config` builder, loop selection, `prepare_server`. |
| `src/koality_gateway/cli.py` | `serve` and `validate-config` CLI commands. |
| `src/koality_gateway/routing.py` | Longest-prefix route selection, model prefix stripping, upstream URL join. |
| `src/koality_gateway/headers.py` | RFC 9110 hop-by-hop and `Connection`-listed header stripping, inbound credential removal, outbound credential injection, response header sanitization, and duplicate-preserving raw header pair encoding. |
| `src/koality_gateway/sse.py` | Incremental WHATWG SSE parser and event/comment serializer. |
| `src/koality_gateway/errors.py` | OpenAI-style JSON error responses and the canonical mid-stream hook failure frame. |
| `src/koality_gateway/upstream.py` | Shared `httpx2.AsyncClient` factory with explicit limits, timeouts, and transport flags. |
| `src/koality_gateway/hooks/base.py` | Hook contract, 7 phase names, `HookContext`, `HookFailure`, failure-policy dispatch helper. |
| `src/koality_gateway/hooks/pipeline.py` | `HookPipeline` phase dispatcher and `StreamHookProcessor` for parsed SSE events. |
| `src/koality_gateway/hooks/redaction.py` | Reference split-token `sk-...` redaction hook with holdback window, bounded pending buffer, and flush behavior. |
| `src/koality_gateway/hooks/telemetry.py` | Bounded non-blocking `TelemetryQueue` and reference read-only `TelemetryRecordingHook`. |
| `src/koality_gateway/hooks/factory.py` | Builds built-in hooks from validated config. |

## Runtime lifecycle

`create_app(config, ...)` validates the config, builds the hook pipeline,
creates the FastAPI app with a lifespan context manager, and sets
`app.state.ready = False` before startup.

Lifespan startup:

1. Creates exactly one `httpx2.AsyncClient` via the configured factory
   (default `create_upstream_client`). Pool limits are set explicitly on both
   `max_connections` and `max_keepalive_connections`; timeout components are
   explicit; `follow_redirects=False`, `http2=False`, `trust_env=False`.
2. Removes `httpx2`'s default `Connection: keep-alive` client header so the
   gateway does not emit a connection-scoped header upstream.
3. Starts the telemetry worker task if any route has an `on_telemetry` hook.
4. Sets `app.state.ready = True`.

Lifespan shutdown (which Uvicorn calls only after draining in-flight requests):

1. Records `shutdown_started_at`, sets `app.state.ready = False`.
2. Cancels and awaits the telemetry worker.
3. Closes the shared upstream client and records `closed_at`.

`GatewayServer.handle_exit(sig, frame)` sets `app.state.ready = False` before
delegating to `uvicorn.Server.handle_exit`. That makes `/readyz` return 503
immediately on a signal while `/livez` remains 200 and in-flight streams finish
within `timeout_graceful_shutdown` (default 45 seconds). The optional
`timeout_lame_duck` window keeps listeners accepting/retiring connections while
readiness is false. Uvicorn is configured with `http="h11"`, `ws="none"`,
`lifespan="on"`, `proxy_headers=True`, explicit `forwarded_allow_ips`, and an
explicit loop: `asyncio` on Windows, `uvloop` on other platforms when importable.

Tests: `tests/test_health_lifespan.py`, `tests/test_drain.py`,
`tests/test_config_cli.py`.

## Request flow: `POST /v1/chat/completions`

1. Read the body bytes and parse JSON only enough to read `model` and `stream`.
   Invalid JSON, non-object bodies, and missing/invalid model return 400 JSON.
2. Select the route whose `prefix` is the longest prefix of `model`; unmatched
   models return 404 JSON (`invalid_request_error`, `model_not_found`).
3. Run `on_route_select` hooks (a mutating hook may redirect to another
   configured route; unknown route names fail closed with 500 JSON).
4. Strip request headers: fixed hop-by-hop set plus every token in all
   `Connection` headers (trimmed, comma-separated, case-insensitive), remove
   `Connection` itself, remove `host`, `content-length`, `accept-encoding`, and
   remove inbound `authorization`, `x-api-key`, and `x-goog-api-key`.
5. Run `on_request_headers` and `on_request_body` hooks on the sanitized
   headers and raw bytes. Read-only hooks cannot change values.
6. Compute the outbound body. If the effective model still contains the route
   prefix and `strip_prefix` is true, only the `model` field is rewritten with
   orjson. Otherwise the exact bytes from step 5 are forwarded.
7. Try each target in order (config validation caps a route at 3 targets):
   - Resolve `api_key_env` from the environment at the outbound boundary; a
     missing variable returns 503 JSON without contacting an upstream.
   - Inject `authorization: Bearer <key>` when a key is configured and add
     `accept-encoding: identity`.
   - Send the request with the shared client.
   - Retry the next target on HTTP 429, HTTP 5xx, `httpx2.TimeoutException`
     (including timeouts before response headers), or `httpx2.NetworkError`
     (including connection refused). Close the failed response with the
     shielded close helper before trying the next target.
   - Any non-retryable response (for example 400, 401, 404) ends failover and
     is returned with sanitized response headers.
8. If every target fails, return 502 JSON (`gateway_upstream_error`,
   `upstream_unavailable`). Once a success response starts streaming to the
   client, no failover is attempted even if the upstream fails mid-stream.

Sanitized upstream response headers use the same hop-by-hop and
`Connection`-listed removal and also drop `content-length`, `transfer-encoding`,
and `content-encoding`; the gateway re-frames responses. Repeated response
fields such as multiple `Set-Cookie` headers are preserved by encoding the
sanitized header pairs as raw ASGI response headers for both streaming and
non-streaming responses; non-streaming bodies get a gateway-computed
`content-length`. `on_response_headers` hooks run before response headers are
sent; fail-closed errors return 500 JSON.

Tests: `tests/test_routing_models.py`, `tests/test_headers.py`,
`tests/test_headers_integration.py`, `tests/test_failover.py`.

## Streaming paths

Both streaming paths iterate `httpx2.Response.aiter_bytes()` and close the
upstream response in a `finally` block via `close_shielded(resp)`, which wraps
`await resp.aclose()` in `anyio.CancelScope(shield=True)`.

**Fast path** — used when the route has no hook declaring `on_response_chunk`
(or when the upstream response is not `text/event-stream`). Chunks are yielded
to `StreamingResponse` exactly as received; the SSE parser is never
constructed. `tests/test_streaming_passthrough.py` monkeypatches the parser to
prove it is not instantiated.

**Hook path** — used when a route has at least one `on_response_chunk` hook and
the upstream response is SSE. Each upstream chunk goes through:

```text
SSEParser.feed(bytes) -> [SSEEvent | SSEComment] -> StreamHookProcessor.process()
  -> StreamHookProcessor.finish() at EOF -> encode_item() -> downstream
```

An incomplete trailing SSE event at EOF is discarded by `SSEParser.finish()`.
Chunk hooks may implement `on_response_end(ctx)` to flush buffered state; the
processor calls it after the parser finishes. Flush failures follow the same
`fail_closed` / `fail_open` policy as chunk failures.

Client disconnect cancels the Starlette streaming task; the generator's
`finally` block closes the upstream response under the shielded cancel scope.
The integration test verifies the mock upstream observes the disconnect in
under 100 ms for both fast-path and hooked streams.

Tests: `tests/test_disconnect.py`, `tests/test_streaming_passthrough.py`,
`tests/test_sse_parser.py`.

## WHATWG SSE parser

`SSEParser` implements the event stream interpretation rules:

- Incremental UTF-8 decoder (`errors="replace"`), so multi-byte characters
  split across byte chunks decode correctly.
- At most one leading `U+FEFF` BOM is stripped at the start of the stream; a
  BOM appearing later is not stripped.
- Line terminators: `CRLF`, bare `CR`, bare `LF`. A `CR` that ends a chunk and
  an `LF` at the start of the next chunk are treated as one terminator.
- Lines beginning with `:` are emitted as `SSEComment` items and do not
  dispatch events.
- Fields are split on the first `:`; at most one leading space is removed from
  the value; fields without a colon have an empty value.
- `data:` lines append to the dispatch buffer and are joined with `\n` on
  dispatch. `event:`, `id:` (ignoring values containing NUL), and numeric
  `retry:` fields are tracked. Unknown fields are ignored.
- A blank line dispatches only when data is buffered. An incomplete trailing
  event at EOF is discarded.

`encode_event`/`encode_comment` serialize parsed items back to SSE. The hook
path is not byte-identical to upstream bytes (it re-encodes parsed events);
the no-hook fast path is byte-identical.

Tests: `tests/test_sse_parser.py`.

## Hook contract

Every hook is an in-process `Hook` with metadata:

- `name`: unique identifier referenced by route config `hooks`.
- `phases`: non-empty subset of `on_request_headers`, `on_request_body`,
  `on_route_select`, `on_upstream_error`, `on_response_headers`,
  `on_response_chunk`, `on_telemetry`. A declared phase must have a matching
  async method.
- `mutating` (boolean): read-only hooks have return values ignored by the
  dispatcher and receive defensive copies of header lists, so in-place edits
  cannot change outbound headers; mutating hooks replace values via their
  returned list.
- `fail_policy`: `fail_closed` or `fail_open`.

Dispatcher behavior:

| Phase | Handler signature (after `ctx`) | Fail-closed behavior |
| --- | --- | --- |
| `on_request_headers` | `headers -> headers \| None` | 500 JSON before upstream |
| `on_request_body` | `body -> bytes \| None` | 500 JSON before upstream |
| `on_route_select` | `selected_route -> str \| None` | 500 JSON before upstream |
| `on_upstream_error` | `status, error -> None` | 500 JSON during failover |
| `on_response_headers` | `headers -> headers \| None` | 500 JSON before response start |
| `on_response_chunk` | `event -> SSEEvent \| list[SSEEvent] \| None` | Canonical mid-stream error frame, then close |
| `on_telemetry` | `event -> None` | Never fails a request (dispatched through fail-open queue) |

Fail-open errors are logged with hook name, phase, and exception type only and
the previous value is kept. Fail-closed errors raise `HookFailure`, which
carries phase and hook name but no payload or secret material.

### Split-token redaction hook

`SplitTokenRedactionHook` (config type `secret-redaction`) is mutating,
`fail_closed`, and handles `on_response_chunk` plus `on_response_end`. It
targets OpenAI Chat Completions SSE events whose `data` is a JSON object with
`choices[].delta.content` strings.

For each choice index it keeps a pending string. New content is appended; when
the pending length exceeds the holdback window `W` (default 64), the hook finds
the release boundary `len(pending) - W`. If a regex match crosses that
boundary, the release boundary shrinks to the match start so the whole token is
held until it ends. The released prefix is redacted and emitted; the rest stays
pending. Matches fully inside the released prefix are replaced with
`[REDACTED]` (configurable). On `data: [DONE]`, the pending text is redacted and
emitted as a synthetic chunk event before `[DONE]`. At EOF the same flush runs
from `on_response_end`. Per-request state lives in `HookContext.state`, so hook
instances are safe to share across concurrent requests.

Retained pending text per choice index is bounded by `max_pending_chars`
(default 4096). If a continuing match (for example a never-ending `sk-...`
token) would keep pending text above that limit, `_release` raises; because the
hook is `fail_closed`, the dispatcher raises `HookFailure`, the stream emits
the canonical mid-stream error frame with no `[DONE]`, and the upstream
response is closed. This bound applies even with a tiny holdback window.

If redaction finds nothing to change in an event, the original event passes
through. Choice chunks whose content is still held emit `delta.content: ""`
while preserving other fields. The default pattern is
`sk-[A-Za-z0-9_-]{8,}`; an incomplete token shorter than the pattern at EOF is
flushed unchanged (it is not a complete match). The hook constructor and
config validation share `compile_redaction_pattern`, which rejects patterns
matching the empty string (such as `.*` or `a*`).

Tests: `tests/test_redaction_hook.py`.

### Mid-stream fail-closed framing

Once a streaming response has started, HTTP status is already committed as 200.
On a fail-closed chunk/end hook error (including redaction pending-buffer
overflow) the gateway yields exactly one frame:

```text
data: {"error":{"message":"response hook failed","type":"gateway_hook_error","code":"hook_failed"}}

```

It does not pass this frame through hooks, emits no `event:` line, appends no
`data: [DONE]`, then breaks the stream and closes the upstream response under
the shielded cancel scope. Byte-exact assertions live in
`tests/test_hooks_integration.py` against `MIDSTREAM_HOOK_ERROR_FRAME` in
`errors.py`.

### Telemetry

Routes that reference a hook with `on_telemetry` get a worker and
`TelemetryQueue(maxsize=config.telemetry_queue_maxsize)`. Request completion
events are constructed in the app with route, status, stream flag, duration,
upstream attempt count, outcome, and request id only (no prompt or response
content). Producers call `put_nowait`; `asyncio.QueueFull` increments the drop
counter and returns immediately. The worker invokes telemetry hooks; any hook
exception is caught and logged without affecting the request or worker. The
reference `TelemetryRecordingHook` keeps a bounded in-memory deque.

Tests: `tests/test_hooks_pipeline.py`, `tests/test_health_lifespan.py`.

## `GET /v1/models`

- `models.mode = "synthesize"`: returns
  `{"object": "list", "data": [...], "first_id": ..., "last_id": ..., "has_more": false}`
  with each model entry shaped as `{"id", "object": "model", "created": 0, "owned_by": "koality-gateway"}`.
  Empty model lists return `first_id`/`last_id` as `null`.
- `models.mode = "passthrough"`: sends a sanitized GET to the first target of
  the configured route (`/models` below `base_url`, preserving the query
  string), injects the target credential from the environment, applies
  `on_request_headers` and `on_response_headers` hooks, and returns the
  upstream status, body bytes, and sanitized content type unmodified. Transport
  failure returns 502 JSON.

Tests: `tests/test_routing_models.py`.

## Configuration and bind policy

`config.py` rejects unknown keys, missing required fields, wrong types,
duplicate route names or prefixes, routes without targets or with more than 3
targets, non-http(s) or credential-bearing `base_url` values, invalid
`api_key_env` names, unknown hook references/types/options, wildcard or invalid
`forwarded_allow_ips`, non-positive timeouts, out-of-range ports/integers,
invalid redaction patterns including empty-string matches, and non-positive
redaction limits (`holdback_window`, `max_pending_chars`). Config parsing,
dataclass-level validation, and the redaction hook constructor share the same
empty-match rule, so both `validate-config` and `serve` reject patterns such
as `.*` with a clear `ConfigError` before hooks are built.

`validate_bind` allows loopback hosts (`127.0.0.0/8`, `::1`, `localhost`) and
refuses anything else unless `allow_unauthenticated_non_loopback` is true (via
config, CLI `--allow-unauthenticated-non-loopback`, or
`KOALITY_GATEWAY_ALLOW_UNAUTHENTICATED_NON_LOOPBACK`). Opt-in non-loopback
startup logs a warning. Tests: `tests/test_config_cli.py`.

## Container and CI

- `Dockerfile`: multi-stage `python:3.14-slim`, pinned
  `ghcr.io/astral-sh/uv:0.14.0` by tag and digest, `ca-certificates`, bytecode
  compilation, dependency-first `uv sync --frozen --no-install-project --no-dev`,
  non-editable install, runtime stage copies only `.venv`, `config/`, and
  `scripts/`, runs as `USER 10001:2000`, exec-form `ENTRYPOINT ["koality-gateway"]`,
  and a Python `urllib` `HEALTHCHECK` against `/livez`.
- `compose.yaml`: read-only root filesystem, `tmpfs` `/tmp` with
  `noexec,nosuid`, `cap_drop: ALL`, `no-new-privileges:true`, user
  `10001:2000`, `stop_grace_period: 60s`, loopback-only published port
  `127.0.0.1:8080:8080`, and the explicit POC non-loopback opt-in flag for the
  container listener.
- `.github/workflows/ci.yml`: Python 3.13 tests with `uv sync --frozen`,
  `uv run --frozen ruff check`, and `uv run --frozen pytest` on Ubuntu and
  Windows; an Ubuntu Docker build and hardened container smoke job checking
  non-root identity, `/livez`, and `/readyz`.

Local static checks: `tests/test_docker_static.py`. Container runtime checks
require Docker and run in CI or another Docker host.
