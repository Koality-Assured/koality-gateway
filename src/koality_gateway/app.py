"""FastAPI application factory and OpenAI-compatible passthrough routes."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import time
import uuid
from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any

import anyio
import httpx2
import orjson
from fastapi import FastAPI, Request
from starlette.responses import Response, StreamingResponse

from .config import GatewayConfig, RouteConfig, validate_config
from .errors import MIDSTREAM_HOOK_ERROR_FRAME, error_response, json_response
from .headers import (
    MissingCredentialError,
    get_header,
    headers_to_raw_pairs,
    inject_upstream_headers,
    resolve_api_key,
    sanitize_request_headers,
    sanitize_response_headers,
    with_replaced_header,
)
from .hooks import (
    Hook,
    HookContext,
    HookFailure,
    HookPipeline,
    StreamHookProcessor,
    TelemetryItem,
    TelemetryQueue,
    build_hooks,
)
from .routing import build_upstream_url, select_route, strip_model_prefix
from .sse import SSEParser, encode_item
from .upstream import create_upstream_client

logger = logging.getLogger("koality_gateway.app")


@dataclass
class GatewayRuntime:
    config: GatewayConfig
    pipeline: HookPipeline
    hooks: tuple[Hook, ...]
    hooks_by_route: dict[str, tuple[Hook, ...]]
    routes_by_name: dict[str, RouteConfig]
    client_factory: Callable[[GatewayConfig], httpx2.AsyncClient]
    client: httpx2.AsyncClient | None = None
    telemetry_queue: TelemetryQueue | None = None
    telemetry_task: asyncio.Task[None] | None = None
    shutdown_started_at: float | None = None
    closed_at: float | None = None


async def close_shielded(resp: httpx2.Response) -> None:
    """Close an upstream response even if the surrounding task is cancelled."""
    with anyio.CancelScope(shield=True):
        await resp.aclose()


def _response(
    body: bytes,
    status_code: int,
    headers: list[tuple[str, str]],
) -> Response:
    """Build a non-streaming response preserving repeated header pairs."""
    raw_headers = headers_to_raw_pairs(headers)
    has_content_length = any(name == b"content-length" for name, _ in raw_headers)
    if not has_content_length and not (status_code < 200 or status_code in (204, 304)):
        raw_headers.append((b"content-length", str(len(body)).encode("latin-1")))
    response = Response(content=body, status_code=status_code)
    response.raw_headers = raw_headers
    return response


def _streaming_response(
    generator: AsyncIterator[bytes],
    status_code: int,
    headers: list[tuple[str, str]],
) -> StreamingResponse:
    """Build a streaming response preserving repeated header pairs."""
    response = StreamingResponse(generator, status_code=status_code)
    response.raw_headers = headers_to_raw_pairs(headers)
    return response


def _emit_request_telemetry(
    state: GatewayRuntime,
    route_name: str | None,
    ctx: HookContext,
    *,
    status: int,
    stream: bool,
    started: float,
    attempts: int,
    outcome: str,
) -> None:
    queue = state.telemetry_queue
    if queue is None or route_name is None:
        return
    hooks = state.hooks_by_route.get(route_name)
    if not hooks:
        return
    telemetry_hooks = tuple(hook for hook in hooks if "on_telemetry" in hook.phases)
    if not telemetry_hooks:
        return
    event: dict[str, Any] = {
        "event": "request_complete",
        "request_id": ctx.request_id,
        "route": route_name,
        "status": status,
        "stream": stream,
        "duration_ms": round((time.monotonic() - started) * 1000.0, 3),
        "upstream_attempts": attempts,
        "outcome": outcome,
    }
    # Non-blocking: a full telemetry queue drops the event and increments a counter.
    queue.enqueue(TelemetryItem(hooks=telemetry_hooks, ctx=ctx, event=event))


async def _telemetry_worker(state: GatewayRuntime) -> None:
    queue = state.telemetry_queue
    if queue is None:
        return
    while True:
        item = await queue.get()
        try:
            await state.pipeline.apply_telemetry(item.hooks, item.ctx, item.event)
        finally:
            queue.task_done()


def create_app(
    config: GatewayConfig,
    *,
    client_factory: Callable[[GatewayConfig], httpx2.AsyncClient] | None = None,
    custom_hooks: Sequence[Hook] | None = None,
) -> FastAPI:
    validate_config(config)
    config_hooks = list(custom_hooks) if custom_hooks is not None else build_hooks(config.hooks)
    pipeline = HookPipeline(config_hooks)
    hooks_by_route = {route.name: pipeline.hooks_for_names(route.hooks) for route in config.routes}
    routes_by_name = {route.name: route for route in config.routes}
    resolved_factory = client_factory or create_upstream_client
    state = GatewayRuntime(
        config=config,
        pipeline=pipeline,
        hooks=tuple(config_hooks),
        hooks_by_route=hooks_by_route,
        routes_by_name=routes_by_name,
        client_factory=resolved_factory,
    )
    has_telemetry = any(
        pipeline.has_phase(hooks, "on_telemetry") for hooks in hooks_by_route.values()
    )

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        client = resolved_factory(config)
        state.client = client
        if has_telemetry:
            state.telemetry_queue = TelemetryQueue(config.telemetry_queue_maxsize)
            state.telemetry_task = asyncio.create_task(_telemetry_worker(state))
        app.state.ready = True
        try:
            yield
        finally:
            state.shutdown_started_at = time.monotonic()
            app.state.ready = False
            task = state.telemetry_task
            if task is not None:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
                state.telemetry_task = None
            await client.aclose()
            state.closed_at = time.monotonic()

    app = FastAPI(
        lifespan=lifespan,
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
    )
    app.state.ready = False
    app.state.gateway = state

    def require_client() -> httpx2.AsyncClient:
        if state.client is None:
            raise RuntimeError("upstream client is not available; lifespan is not running")
        return state.client

    def fail_chat(
        route_name: str | None,
        ctx: HookContext,
        started: float,
        attempts: int,
        message: str,
        *,
        status_code: int,
        error_type: str = "invalid_request_error",
        code: str | None = None,
        outcome: str = "rejected",
    ) -> Response:
        _emit_request_telemetry(
            state,
            route_name,
            ctx,
            status=status_code,
            stream=ctx.stream,
            started=started,
            attempts=attempts,
            outcome=outcome,
        )
        return error_response(
            message,
            status_code=status_code,
            error_type=error_type,
            code=code,
        )

    @app.get("/livez")
    async def livez() -> Response:
        return json_response({"status": "alive"})

    @app.get("/readyz")
    async def readyz(request: Request) -> Response:
        if request.app.state.ready:
            return json_response({"status": "ready"})
        return json_response({"status": "not_ready"}, status_code=503)

    @app.get("/v1/models")
    async def list_models(request: Request) -> Response:
        started = time.monotonic()
        ctx = HookContext(request_id=uuid.uuid4().hex, method="GET", path="/v1/models")
        models_cfg = config.models
        if models_cfg.mode == "synthesize":
            data = [
                {
                    "id": model_id,
                    "object": "model",
                    "created": 0,
                    "owned_by": "koality-gateway",
                }
                for model_id in models_cfg.models
            ]
            payload = {
                "object": "list",
                "data": data,
                "first_id": data[0]["id"] if data else None,
                "last_id": data[-1]["id"] if data else None,
                "has_more": False,
            }
            return json_response(payload)

        assert models_cfg.route is not None
        route = routes_by_name[models_cfg.route]
        ctx.route_name = route.name
        hooks = hooks_by_route[route.name]
        headers = sanitize_request_headers(request.scope["headers"])
        try:
            headers = await pipeline.request_headers(hooks, ctx, headers)
        except HookFailure:
            return error_response(
                "request hook failed",
                status_code=500,
                error_type="gateway_hook_error",
                code="hook_failed",
            )
        target = route.targets[0]
        attempts = 1

        def fail_models(
            message: str,
            *,
            status_code: int,
            code: str,
            outcome: str,
        ) -> Response:
            _emit_request_telemetry(
                state,
                route.name,
                ctx,
                status=status_code,
                stream=False,
                started=started,
                attempts=attempts,
                outcome=outcome,
            )
            return error_response(
                message,
                status_code=status_code,
                error_type="gateway_upstream_error",
                code=code,
            )

        try:
            api_key = resolve_api_key(target.api_key_env, os.environ)
        except MissingCredentialError:
            return fail_models(
                "upstream credential is not configured",
                status_code=503,
                code="upstream_credential_unavailable",
                outcome="error",
            )
        out_headers = inject_upstream_headers(headers, api_key=api_key)
        url = build_upstream_url(target.base_url, "models", request.url.query)
        try:
            upstream = await require_client().request("GET", url, headers=out_headers)
        except httpx2.HTTPError:
            return fail_models(
                "upstream request failed",
                status_code=502,
                code="upstream_unavailable",
                outcome="upstream_error",
            )
        resp_headers = sanitize_response_headers(list(upstream.headers.multi_items()))
        try:
            resp_headers = await pipeline.response_headers(hooks, ctx, resp_headers)
        except HookFailure:
            return error_response(
                "response hook failed",
                status_code=500,
                error_type="gateway_hook_error",
                code="hook_failed",
            )
        _emit_request_telemetry(
            state,
            route.name,
            ctx,
            status=upstream.status_code,
            stream=False,
            started=started,
            attempts=attempts,
            outcome="complete",
        )
        return _response(upstream.content, upstream.status_code, resp_headers)

    @app.post("/v1/chat/completions")
    async def chat_completions(request: Request) -> Response:
        return await handle_chat_completions(request)

    async def handle_chat_completions(request: Request) -> Response:
        started = time.monotonic()
        ctx = HookContext(
            request_id=uuid.uuid4().hex,
            method="POST",
            path="/v1/chat/completions",
        )
        route_name: str | None = None
        attempts = 0
        raw_body = await request.body()

        try:
            payload = orjson.loads(raw_body)
        except orjson.JSONDecodeError:
            return fail_chat(
                route_name,
                ctx,
                started,
                attempts,
                "Request body must be valid JSON.",
                status_code=400,
                code="invalid_json",
            )
        if not isinstance(payload, dict):
            return fail_chat(
                route_name,
                ctx,
                started,
                attempts,
                "Request body must be a JSON object.",
                status_code=400,
                code="invalid_request",
            )
        model = payload.get("model")
        if not isinstance(model, str) or not model:
            return fail_chat(
                route_name,
                ctx,
                started,
                attempts,
                "Request body must include a string 'model' field.",
                status_code=400,
                code="invalid_model",
            )
        ctx.model = model
        ctx.stream = payload.get("stream") is True
        route = select_route(config.routes, model)
        if route is None:
            return fail_chat(
                route_name,
                ctx,
                started,
                attempts,
                f"The model {model!r} is not routed by this gateway.",
                status_code=404,
                code="model_not_found",
            )
        route_name = route.name
        ctx.route_name = route.name
        hooks = hooks_by_route[route.name]

        try:
            selected_name = await pipeline.route_select(hooks, ctx, route.name)
        except HookFailure:
            return fail_chat(
                route_name,
                ctx,
                started,
                attempts,
                "request hook failed",
                status_code=500,
                error_type="gateway_hook_error",
                code="hook_failed",
                outcome="hook_failed",
            )
        if selected_name != route.name:
            redirected = routes_by_name.get(selected_name)
            if redirected is None:
                return fail_chat(
                    route_name,
                    ctx,
                    started,
                    attempts,
                    "request hook selected an unknown route",
                    status_code=500,
                    error_type="gateway_hook_error",
                    code="hook_failed",
                    outcome="hook_failed",
                )
            route = redirected
            route_name = route.name
            ctx.route_name = route.name
            hooks = hooks_by_route[route.name]

        sanitized_headers = sanitize_request_headers(request.scope["headers"])
        try:
            sanitized_headers = await pipeline.request_headers(hooks, ctx, sanitized_headers)
            body = await pipeline.request_body(hooks, ctx, raw_body)
        except HookFailure:
            return fail_chat(
                route_name,
                ctx,
                started,
                attempts,
                "request hook failed",
                status_code=500,
                error_type="gateway_hook_error",
                code="hook_failed",
                outcome="hook_failed",
            )

        effective_model = model
        if body != raw_body:
            try:
                mutated = orjson.loads(body)
            except orjson.JSONDecodeError:
                mutated = None
            if (
                not isinstance(mutated, dict)
                or not isinstance(mutated.get("model"), str)
                or not mutated["model"]
            ):
                return fail_chat(
                    route_name,
                    ctx,
                    started,
                    attempts,
                    "request hook produced an invalid request body",
                    status_code=500,
                    error_type="gateway_hook_error",
                    code="hook_failed",
                    outcome="hook_failed",
                )
            payload = mutated
            effective_model = mutated["model"]

        rewritten_model = strip_model_prefix(effective_model, route)
        outbound_body = body
        if rewritten_model != effective_model:
            out_payload = dict(payload)
            out_payload["model"] = rewritten_model
            outbound_body = orjson.dumps(out_payload)

        for target in route.targets:
            attempts += 1
            try:
                api_key = resolve_api_key(target.api_key_env, os.environ)
            except MissingCredentialError:
                return fail_chat(
                    route_name,
                    ctx,
                    started,
                    attempts,
                    "upstream credential is not configured",
                    status_code=503,
                    error_type="gateway_upstream_error",
                    code="upstream_credential_unavailable",
                    outcome="error",
                )
            out_headers = inject_upstream_headers(sanitized_headers, api_key=api_key)
            url = build_upstream_url(target.base_url, "chat/completions", request.url.query)
            client = require_client()
            try:
                upstream_request = client.build_request(
                    "POST",
                    url,
                    headers=out_headers,
                    content=outbound_body,
                )
                resp = await client.send(upstream_request, stream=True)
            except (httpx2.TimeoutException, httpx2.NetworkError) as exc:
                try:
                    await pipeline.upstream_error(hooks, ctx, None, type(exc).__name__)
                except HookFailure:
                    return fail_chat(
                        route_name,
                        ctx,
                        started,
                        attempts,
                        "request hook failed",
                        status_code=500,
                        error_type="gateway_hook_error",
                        code="hook_failed",
                        outcome="hook_failed",
                    )
                continue
            except httpx2.HTTPError as exc:
                logger.warning("upstream request error (%s)", type(exc).__name__)
                try:
                    await pipeline.upstream_error(hooks, ctx, None, type(exc).__name__)
                except HookFailure:
                    return fail_chat(
                        route_name,
                        ctx,
                        started,
                        attempts,
                        "request hook failed",
                        status_code=500,
                        error_type="gateway_hook_error",
                        code="hook_failed",
                        outcome="hook_failed",
                    )
                continue

            if resp.status_code == 429 or resp.status_code >= 500:
                status = resp.status_code
                await close_shielded(resp)
                try:
                    await pipeline.upstream_error(hooks, ctx, status, "retryable_status")
                except HookFailure:
                    return fail_chat(
                        route_name,
                        ctx,
                        started,
                        attempts,
                        "request hook failed",
                        status_code=500,
                        error_type="gateway_hook_error",
                        code="hook_failed",
                        outcome="hook_failed",
                    )
                continue

            resp_headers = sanitize_response_headers(list(resp.headers.multi_items()))
            try:
                resp_headers = await pipeline.response_headers(hooks, ctx, resp_headers)
            except HookFailure:
                await close_shielded(resp)
                return fail_chat(
                    route_name,
                    ctx,
                    started,
                    attempts,
                    "response hook failed",
                    status_code=500,
                    error_type="gateway_hook_error",
                    code="hook_failed",
                    outcome="hook_failed",
                )

            if ctx.stream:
                content_type = get_header(resp_headers, "content-type") or "text/event-stream"
                use_hooks = pipeline.has_chunk_hooks(
                    hooks
                ) and content_type.lower().lstrip().startswith("text/event-stream")
                stream_headers = with_replaced_header(resp_headers, "content-type", content_type)
                generator = stream_upstream_response(
                    resp=resp,
                    hooks=hooks,
                    ctx=ctx,
                    route_name=route.name,
                    started=started,
                    attempts=attempts,
                    use_hook_path=use_hooks,
                    status_code=resp.status_code,
                )
                return _streaming_response(generator, resp.status_code, stream_headers)

            try:
                body_bytes = await resp.aread()
            except httpx2.HTTPError:
                return fail_chat(
                    route_name,
                    ctx,
                    started,
                    attempts,
                    "upstream response was interrupted",
                    status_code=502,
                    error_type="gateway_upstream_error",
                    code="upstream_unavailable",
                    outcome="upstream_error",
                )
            finally:
                await close_shielded(resp)
            _emit_request_telemetry(
                state,
                route.name,
                ctx,
                status=resp.status_code,
                stream=False,
                started=started,
                attempts=attempts,
                outcome="complete",
            )
            return _response(body_bytes, resp.status_code, resp_headers)

        return fail_chat(
            route_name,
            ctx,
            started,
            attempts,
            "all upstream targets failed",
            status_code=502,
            error_type="gateway_upstream_error",
            code="upstream_unavailable",
            outcome="upstream_error",
        )

    async def stream_upstream_response(
        *,
        resp: httpx2.Response,
        hooks: tuple[Hook, ...],
        ctx: HookContext,
        route_name: str,
        started: float,
        attempts: int,
        use_hook_path: bool,
        status_code: int,
    ) -> AsyncIterator[bytes]:
        outcome = "complete"
        try:
            if use_hook_path:
                parser = SSEParser()
                processor = StreamHookProcessor(pipeline, hooks, ctx)
                failed = False
                async for raw_chunk in resp.aiter_bytes():
                    items = parser.feed(raw_chunk)
                    if not items:
                        continue
                    try:
                        out_items = await processor.process(items)
                    except HookFailure:
                        outcome = "hook_failed"
                        failed = True
                        yield MIDSTREAM_HOOK_ERROR_FRAME
                        break
                    for item in out_items:
                        yield encode_item(item)
                if not failed:
                    parser.finish()
                    try:
                        tail = await processor.finish()
                    except HookFailure:
                        outcome = "hook_failed"
                        yield MIDSTREAM_HOOK_ERROR_FRAME
                    else:
                        for item in tail:
                            yield encode_item(item)
            else:
                # Fast path: raw byte passthrough; SSE parser is never constructed.
                async for chunk in resp.aiter_bytes():
                    yield chunk
        except (httpx2.HTTPError, httpx2.StreamError) as exc:
            outcome = "upstream_error"
            logger.warning("upstream stream ended early (%s)", type(exc).__name__)
        except asyncio.CancelledError:
            outcome = "cancelled"
            raise
        except GeneratorExit:
            outcome = "cancelled"
            raise
        finally:
            await close_shielded(resp)
            _emit_request_telemetry(
                state,
                route_name,
                ctx,
                status=status_code,
                stream=True,
                started=started,
                attempts=attempts,
                outcome=outcome,
            )

    return app
