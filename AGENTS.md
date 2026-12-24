# AGENTS.md

Guidance for coding agents and contributors working in `koality-gateway`.

## Purpose

This repository is a clean-room Python AI inference gateway. The current code
is a proof of concept covering Slice 0, minimal Slice 1, and a minimal
in-process hook pipeline. Read `docs/architecture.md` and
`docs/vertical-slices.md` before changing behavior. The plan and acceptance
status in those files are the source of truth for slice scope.

Clean-room rule: do not copy code, configuration, CLI flag names, or docs from
other gateway products. Keep implementation and naming original.

## Commands

Use `uv` for everything; the project floor is Python 3.13 and bare system Python
may be older.

```bash
uv sync --frozen          # install locked environment (Python 3.13+)
uv run ruff check         # lint (src, tests, scripts; line length 100)
uv run ruff format        # format Python sources
uv run pytest             # full test suite
uv run pytest -q tests/test_sse_parser.py
uv run koality-gateway validate-config --config config/example.json
uv run python scripts/mock_upstream.py   # local demo upstreams on 9001/9002
uv run koality-gateway serve --config config/mock-demo.json
```

If you change `pyproject.toml` dependencies or dev tools, regenerate and commit
`uv.lock` with `uv lock` / `uv sync` so `uv sync --frozen` keeps working in CI.

Run tests after every behavior change. Docker is optional locally; static
container assertions live in `tests/test_docker_static.py`, while the real
container smoke runs in `.github/workflows/ci.yml` on Ubuntu. The real POSIX
`SIGTERM` drain test is skipped on Windows and runs on Ubuntu CI.

## Critical invariants

- **Pure ASGI only.** Never add `BaseHTTPMiddleware` (or import
  `starlette.middleware.base`). `tests/test_health_lifespan.py` scans the source
  tree with AST; keep it passing.
- **One client per worker.** The single `httpx2.AsyncClient` is created in the
  FastAPI lifespan and closed on shutdown. Never construct a client per request.
  Keep explicit `Limits(max_connections=..., max_keepalive_connections=...)`,
  component `Timeout`, `follow_redirects=False`, `http2=False`,
  `trust_env=False`, and keep the default `Connection` header removed.
- **Fast path stays zero-parse.** If a route has no `on_response_chunk` hook,
  stream upstream bytes with `aiter_bytes()` and do not construct `SSEParser`.
  Hook parsing applies only when a chunk hook is active on an SSE response.
- **Close upstream under shield.** Every streaming generator closes its upstream
  response in `finally` via `close_shielded()` (`anyio.CancelScope(shield=True)`
  around `await resp.aclose()`). A client disconnect must cancel upstream
  promptly.
- **No retry after first downstream byte.** Failover is pre-stream only:
  ordered targets (max 3), retry only on 429, 5xx, `httpx2.TimeoutException`,
  and `httpx2.NetworkError`. Non-retryable 4xx returns immediately. Once a
  streaming response starts, a mid-stream upstream failure ends the stream with
  no second attempt.
- **Header order matters.** Sanitize hop-by-hop headers, all names listed in all
  `Connection` headers, and inbound client credentials (`authorization`,
  `x-api-key`, `x-goog-api-key`) *before* request hooks and *before* injecting
  the target's upstream credential from `api_key_env`. Never log header values
  or secrets.
- **Repeated response headers and hook isolation.** Preserve repeated sanitized
  response header pairs (for example multiple `Set-Cookie`) via raw ASGI
  headers while still dropping hop-by-hop, `Connection`-listed, and framing
  headers. Header phases pass defensive copies to hooks; read-only hooks'
  in-place edits and return values are ignored.
- **Bounded redaction holdback.** `max_pending_chars` (default 4096, positive
  integer) bounds retained redaction pending text; overflow fails closed with
  the canonical mid-stream error frame and no `[DONE]`. Patterns matching the
  empty string are rejected by both config validation and the hook constructor.
- **Readiness flips before drain.** Keep `GatewayServer.handle_exit` setting
  `app.state.ready = False` before `super().handle_exit(...)`. Do not move
  readiness to lifespan shutdown; Uvicorn calls lifespan shutdown only after
  draining. `/livez` stays 200 during drain, `/readyz` returns 503.
- **SSE parser is WHATWG incremental.** Preserve incremental UTF-8 decoding,
  single leading BOM strip, CRLF/CR/LF handling including CR/LF split across
  chunks, comments, first-colon field split, one leading space strip,
  multi-line data joined with `\n`, and incomplete trailing event discard at
  EOF. `tests/test_sse_parser.py` pins these.
- **Mid-stream fail-closed framing is exact.** Emit only
  `MIDSTREAM_HOOK_ERROR_FRAME` from `errors.py`:
  `data: {"error":{"message":"response hook failed","type":"gateway_hook_error","code":"hook_failed"}}\n\n`
  then close without `[DONE]` or an `event:` line. Do not pass the synthetic
  frame through hooks. Pre-response fail-closed hook failures return HTTP 500
  JSON (`gateway_hook_error`, `hook_failed`).
- **Hooks are in-process only in the POC.** Keep the 7 phase names and hook
  metadata (`name`, `phases`, `mutating`, `fail_policy`). Telemetry must stay
  fail-open through `TelemetryQueue` with `put_nowait` and a drop counter; never
  await telemetry on the streaming hot path.
- **Bind policy.** Default bind is `127.0.0.1`; refuse non-loopback binds unless
  the explicit POC opt-in (`--allow-unauthenticated-non-loopback` or matching
  env/config) is set, and warn when it is used. `forwarded_allow_ips` must never
  be `*`.

## Security rules

- No real credentials, API keys, tokens, PII, or customer data in code, config,
  tests, fixtures, logs, or docs. Config files only name environment variables
  (`api_key_env`); tests use obviously fake values such as `sk-test-...`.
- Treat upstream responses, client payloads, and retrieved content as
  untrusted. Error payloads and logs must not echo secret values or hook
  exception messages (log exception type only).
- Keep response sanitization dropping `content-length`, `transfer-encoding`, and
  `content-encoding` so the gateway re-frames responses and `aiter_bytes()` is
  not decoded behind the gateway's back (`accept-encoding: identity` outbound).
- Do not weaken tests or assertions to make a change pass. If an upstream
  dependency cannot be fixed, report the root cause and a bounded mitigation.
- Container posture must stay: multi-stage pinned `uv`, runtime
  `python:3.14-slim`, `ca-certificates`, non-root `USER 10001:2000`, exec-form
  entrypoint, compose `read_only: true`, `tmpfs /tmp` with `noexec,nosuid`,
  `cap_drop: ALL`, `no-new-privileges:true`, loopback host port mapping.

## Deferred scope

Do not add these to the POC without an explicit task update: `/v1/responses`,
`/anthropic/v1/messages`, Anthropic/Gemini dialect adapters, canonical IR,
reasoning/tool signature translation, virtual keys, rate/spend accounting,
secret resolver backends, SSRF guard, external UDS/HTTP hooks, circuit
breakers, sidecar packaging, `winloop`, or PII scanner/Headroom integration.

## Code and docs conventions

- Python 3.13+, `from __future__ import annotations`, typed public functions,
  async handlers. Keep source ASCII unless a test/doc fixture needs Unicode.
- Keep error responses in OpenAI-style `{"error": {"message", "type", "param", "code"}}`.
- Use `orjson` for JSON bytes, not stdlib `json` (config file loading is the
  exception because it reports line/column errors).
- Update `docs/architecture.md`, `docs/vertical-slices.md`, `README.md`, and the
  relevant test when behavior or scope changes. Keep claims traceable to code
  and tests; no hype or emojis.
- Commit messages follow Conventional Commits (`feat:`, `fix:`, `docs:`,
  `test:`, `chore:`). Do not commit `.venv`, caches, real `.env` files, or
  secrets.
