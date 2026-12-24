# Vertical slices and POC status

This document tracks the Slice 0-5 delivery plan for `koality-gateway` and the
acceptance status of the current proof of concept (Slice 0 + minimal Slice 1 +
minimal in-process hook pipeline).

## Slice plan

| Slice | Scope | Exit gate |
| --- | --- | --- |
| **Slice 0: Pure-ASGI skeleton and hardened container** | FastAPI app factory, pure-ASGI stack, lifespan-managed single `httpx2.AsyncClient`, orjson responses, `/livez` and `/readyz`, custom Uvicorn server with readiness drain, CLI, pinned `uv` multi-stage container, hardened compose, CI. | Locked install, lint, and tests pass on Windows and Ubuntu; zero `BaseHTTPMiddleware`; one client created/closed per worker; `handle_exit` flips readiness before lifespan shutdown; container smoke runs as UID/GID `10001:2000` on a read-only rootfs. |
| **Slice 1: OpenAI passthrough, routing, failover, SSE** | `/v1/models`, `/v1/chat/completions`, longest-prefix static routes, model prefix strip, ordered pre-stream failover (max 3), header sanitization and outbound credential injection, disconnect cancellation, raw SSE passthrough. | Passthrough byte identity for WHATWG edge cases; smuggling tests pass; failover on 429/5xx/timeout/refused; 4xx no failover; no retry after first byte; disconnect cancels upstream promptly. |
| **Slice 2: Multi-protocol normalization** | `/v1/responses`, `/anthropic/v1/messages`, Anthropic and Gemini adapters, canonical IR, tool-call JSON parity, reasoning/tool signatures, usage normalization. | Golden-transcript conformance across dialects, tools, and thinking signatures. |
| **Slice 3: Secrets and governance** | Secret resolver backends (`env://`, OS keyring, envelope reveal), hashed virtual keys, RPM/TPM/USD accounting, model allowlists, SSRF egress validation, hard forwarded-header allowlists. | Security suite proves SSRF metadata URLs blocked, unauthenticated remote bind refused, headless keyring fails closed, limits cut off at exact thresholds. |
| **Slice 4: Full hybrid hook pipeline** | PII scanner integration, Headroom compression bridge, cache-prefix preservation, bounded thread offload for CPU-heavy hooks, scaling/circuit-breaker controls. | Split-token canary 100% redacted; Anthropic cache-prefix hash stable across compression; telemetry overflow never stalls SSE. |
| **Slice 5: External hook transport** | External hooks over UDS on Linux/OCI and authenticated loopback HTTP on Windows, per-phase timeout budgets, consecutive-failure circuit breakers, sidecar packaging. | Two-container UDS test passes with non-root read-only containers and deterministic failure behavior. |

Per-upstream circuit breakers from the original Slice 1 sketch are deferred to a
later slice; the POC ships only the ordered failover chain.

## Current POC scope

Implemented in this repository:

- **Slice 0**: complete for the host-verified scope; container gates are wired
  for CI and listed as pending local verification below.
- **Minimal Slice 1**: `/v1/models` (passthrough or synthesized OpenAI list
  shape) and `/v1/chat/completions` (streaming and non-streaming passthrough)
  with static longest-prefix routing, prefix stripping, failover chains,
  header sanitization, credential injection, disconnect cancellation, and raw
  SSE passthrough.
- **Minimal in-process hook pipeline**: seven named phases, hook metadata
  (`name`, `phases`, `mutating`, `fail_policy`), async handlers, defensive
  header copies for read-only hooks, fast-path bypass when no `on_response_chunk`
  hook applies, WHATWG SSE parser, reference split-token `secret-redaction`
  hook with holdback window, bounded `max_pending_chars` fail-closed overflow,
  and `fail_closed` policy, canonical mid-stream error frame, repeated response
  header preservation, and a bounded fail-open telemetry queue with drop
  counter and reference recording hook.

Explicitly deferred from the POC:

- Slice 2: `/v1/responses`, `/anthropic/v1/messages`, Anthropic/Gemini
  dialect adapters, canonical IR, reasoning signatures, usage normalization.
- Slice 3: virtual keys, secret resolver backends, RPM/TPM/USD limits, SSRF
  layer, model allowlists.
- Slice 4 remainder: PII scanner integration, Headroom bridge, cache-prefix
  hashing, thread-pool offload.
- Slice 5: external UDS/HTTP hooks, circuit breakers, sidecar packaging,
  `winloop`.
- Per-upstream circuit breakers.

## Acceptance gates

Status reflects the local Windows host run (Python 3.13.16 via uv, uv 0.12.23,
no Docker CLI) and what CI is configured to verify on Ubuntu.

### Slice 0

| Gate | Status | Evidence |
| --- | --- | --- |
| `uv sync --frozen` and `uv run pytest` pass on Windows host with uv-managed Python 3.13. | Verified locally | `uv.lock` committed; `199 passed, 1 skipped` on 2026-12-24. |
| Zero `BaseHTTPMiddleware` in the app stack. | Verified locally | `tests/test_health_lifespan.py::test_zero_base_http_middleware_ast_scan`. |
| Lifespan creates one `httpx2.AsyncClient` per worker and closes it on shutdown. | Verified locally | `test_lifespan_creates_one_client_with_explicit_settings_and_closes_it`, `test_upstream_client_has_explicit_pool_timeout_and_transport_flags`. |
| `/livez` 200 after startup; `/readyz` 200 only after lifespan startup completes. | Verified locally | `test_ready_is_false_before_lifespan_starts`, `test_readyz_returns_503_and_livez_200_before_lifespan_startup`, `test_livez_and_readyz_after_startup`. |
| Simulated `handle_exit` flips `/readyz` to 503 while `/livez` stays 200; in-flight SSE completes; lifespan shutdown runs after stream completion. | Verified locally | `tests/test_drain.py::test_simulated_handle_exit_drains_inflight_sse_and_shuts_down_lifespan_after_stream`. |
| Real POSIX `SIGTERM` subprocess drain completes an in-flight SSE stream. | Configured, skipped on Windows | `tests/test_drain.py::test_real_sigterm_subprocess_drains_inflight_sse` runs on Ubuntu CI. |
| Container builds and runs with `--read-only --cap-drop ALL --security-opt no-new-privileges`, UID/GID `10001:2000`, non-root probe check. | Not run locally (no Docker CLI); wired for Ubuntu CI | `.github/workflows/ci.yml` `container` job; static checks in `tests/test_docker_static.py`. |
| Container real `SIGTERM` drain against a 5s+ mock SSE stream. | Pending container/CI validation | The POSIX subprocess test covers the application drain path on Ubuntu; container-level drain remains to be exercised on a Docker host. |
| Entrypoint is exec-form; `http`/`loop` are explicitly configured. | Verified locally (static/config) | `tests/test_docker_static.py::test_dockerfile_is_multistage_pinned_and_hardened`, `tests/test_config_cli.py::test_loop_and_uvicorn_config_are_explicit`. |

### Slice 1

| Gate | Status | Evidence |
| --- | --- | --- |
| `GET /v1/models` returns valid OpenAI list JSON (passthrough or synthesized with `first_id`/`last_id`/`has_more`). | Verified locally | `tests/test_routing_models.py::test_models_synthesize_openai_list_shape`, `test_models_passthrough_is_unmodified_and_sanitizes_headers`. |
| Streaming no-hook route proxies mock SSE bytes unchanged for CRLF/CR/LF/BOM/split UTF-8/comment fixtures. | Verified locally | `tests/test_streaming_passthrough.py::test_raw_sse_passthrough_is_byte_identical_for_whatwg_edge_cases`. |
| Non-streaming chat completion returns upstream status, content type, and body. | Verified locally | `tests/test_streaming_passthrough.py::test_non_streaming_passthrough_preserves_status_content_type_and_body`, `tests/test_failover.py::test_non_streaming_failover_returns_second_target_json`. |
| Longest-prefix selection routes `openai/...` and `ollama/...` to the intended upstream; unmatched model returns OpenAI-style 404 JSON. | Verified locally | `tests/test_routing_models.py::test_longest_prefix_selection_and_model_prefix_stripping`, `test_unmatched_model_returns_openai_404_json`. |
| Hop-by-hop and `Connection`-listed headers are stripped before credential injection; `Connection: Authorization` / `Connection: X-Api-Key` smuggling reaches the upstream as only the injected credential. | Verified locally | `tests/test_headers_integration.py::test_hop_by_hop_connection_listed_and_inbound_credentials_never_reach_upstream`, `tests/test_headers.py`. |
| Pre-stream 429, 503, timeout, and connection refused fail over; 400 does not; attempt counters match. | Verified locally | `tests/test_failover.py` (429, 503, read timeout before headers, refused, 400, 401, exhausted targets). |
| No retry after the first downstream SSE byte. | Verified locally | `tests/test_failover.py::test_no_retry_after_first_downstream_byte`. |
| Client disconnect cancels upstream within 100 ms and runs shielded `aclose()`. | Verified locally | `tests/test_disconnect.py` (raw and hooked streams; shielded close unit tests). |
| Repeated sanitized response headers (multiple `Set-Cookie`) are forwarded intact for streaming and non-streaming paths while hop-by-hop/framing headers stay dropped. | Verified locally | `tests/test_headers.py::test_response_header_pairs_preserve_repeated_fields_and_raw_encoding`, `tests/test_headers_integration.py::test_repeated_set_cookie_response_headers_preserved_non_streaming`, `test_repeated_set_cookie_response_headers_preserved_streaming`, `tests/test_routing_models.py::test_models_passthrough_is_unmodified_and_sanitizes_headers`. |
| Header-phase hooks only observe defensive copies; read-only hooks cannot mutate headers in place or via return values. | Verified locally | `tests/test_hooks_pipeline.py::test_read_only_header_hooks_cannot_mutate_headers_in_place`, `tests/test_hooks_integration.py::test_read_only_header_hooks_cannot_tamper_request_or_response_headers`. |

### Minimal hook pipeline

| Gate | Status | Evidence |
| --- | --- | --- |
| Fast-path route with no `on_response_chunk` hook never instantiates the SSE parser. | Verified locally | `tests/test_streaming_passthrough.py::test_fast_path_does_not_instantiate_sse_parser`. |
| Reference redaction hook redacts a canary split across 3 SSE deltas 100% via the holdback window. | Verified locally | `tests/test_redaction_hook.py::test_canary_split_across_three_deltas_is_fully_redacted`, `tests/test_hooks_integration.py::test_redaction_hook_end_to_end_redacts_split_canary`. |
| Redaction pending buffer is bounded by `max_pending_chars`; continuing-match overflow fails closed with the canonical mid-stream frame, no `[DONE]`, and closes upstream. | Verified locally | `tests/test_redaction_hook.py::test_pending_buffer_limit_fails_closed_for_continuing_match`, `tests/test_hooks_integration.py::test_redaction_pending_limit_fails_closed_with_canonical_frame`. |
| Empty-matching redaction patterns (`.*`, `a*`) are rejected with a clear `ConfigError` by `validate-config` and `serve`, matching the hook constructor rule. | Verified locally | `tests/test_config_cli.py::test_cli_rejects_empty_matching_redaction_patterns`, `test_validate_config_rejects_empty_matching_pattern_and_pending_limit`, `tests/test_redaction_hook.py::test_invalid_hook_options_rejected`. |
| WHATWG parser units cover BOM, CRLF/CR/LF, CR/LF chunk boundary, multi-line data, comments, leading-space stripping, EOF discard, `[DONE]` passthrough. | Verified locally | `tests/test_sse_parser.py`. |
| `fail_closed` pre-response hook error returns HTTP 500 JSON; mid-stream hook error emits one `data: {"error": ...}\n\n` frame, no `[DONE]`, closes upstream and client stream. | Verified locally | `tests/test_hooks_integration.py`. |
| Hook ordering/phases documented; only in-process hooks registered. | Documented and tested | `docs/architecture.md`, `src/koality_gateway/hooks/base.py`, `tests/test_hooks_pipeline.py::test_phase_names_match_contract`. |
| Telemetry queue overflow drops non-blockingly and increments the drop counter. | Verified locally | `tests/test_hooks_pipeline.py::test_telemetry_queue_overflow_is_non_blocking_and_counted`; integration in `tests/test_health_lifespan.py::test_telemetry_hook_receives_event_via_bounded_queue`. |

### Explicitly deferred gates

No virtual keys, rate/spend state, external hooks, multi-provider dialects,
Anthropic/Gemini adapters, circuit breaker, or `winloop` exist in the POC.
Config parsing rejects unknown hook types, and no code path registers an
external hook transport.

## Local verification record

Commands run on the Windows host (2026-12-24):

```text
uv sync
uv run ruff check
uv run pytest
```

Result: `199 passed, 1 skipped` (the skipped test is the POSIX-only real
`SIGTERM` subprocess drain test). `uv.lock` was generated by host uv 0.12.23
(lockfile format version 1, revision 5); CI uses uv 0.14.0 and Python 3.13.

## Remaining unverified items

- Docker image build, read-only root filesystem runtime, non-root probe check,
  and compose startup (no Docker CLI on the local host; configured in CI).
- Container-level real `SIGTERM` drain against a long SSE stream (application
  drain path is covered by the POSIX subprocess test in Ubuntu CI; container
  smoke in CI currently checks build, non-root identity, `/livez`, and
  `/readyz`).
- Linux `uvloop` loop selection in the CLI subprocess path (selected by
  `select_loop()` on non-Windows when `uvloop` is installed; Ubuntu CI runs the
  same tests with uvloop available).
- Compatibility of the uv 0.12.23-generated lockfile with uv 0.14.0 in CI
  (expected compatible; `uv sync --frozen` in CI verifies).
- External internet upstreams and real provider credentials (no real secrets
  are used or required by the POC tests).

## Known POC limitations and deviations from the validation note

- `httpx2==2.18.2` is used (no `httpx` installed). `httpx2` adds a default
  `Connection: keep-alive` client header; the gateway removes it from the
  client's default headers so no connection-scoped header is sent upstream.
- Request header hooks run after sanitization and before credential injection,
  so hooks never see inbound client credentials and cannot mutate the injected
  upstream credential.
- `on_response_chunk` hooks apply to SSE responses (`text/event-stream`) on
  streaming requests. Non-streaming responses and non-SSE responses are passed
  through without chunk-hook parsing.
- `on_response_end` is an optional flush callback on chunk hooks, not an
  eighth phase; the seven documented phases remain unchanged.
- `/v1/models` passthrough uses the first target of the configured route only;
  failover chains apply to `/v1/chat/completions`.
- Failover covers `429`, `5xx`, pre-header timeout (`httpx2.TimeoutException`),
  and network/connect errors (`httpx2.NetworkError`, including
  `ConnectError`). Redirects are disabled, so `3xx` responses are passed
  through rather than followed or retried.
- `create_app(..., custom_hooks=...)` is a test seam for injecting custom
  in-process hooks without adding external hook registration; production config
  only builds the built-in `secret-redaction` and `telemetry` hook types.
- Outbound requests force `accept-encoding: identity` and response sanitization
  drops `content-encoding`, so `aiter_bytes()` passthrough is not silently
  decoded from a compressed upstream body.
- The `secret-redaction` hook is a reference pattern (`sk-[A-Za-z0-9_-]{8,}`)
  over OpenAI `choices[].delta.content`; it is not a general PII scanner.
