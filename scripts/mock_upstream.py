"""Local demo mock upstreams for config/mock-demo.json.

Run with:
    uv run python scripts/mock_upstream.py

Starts two loopback OpenAI-compatible mock servers:
  - http://127.0.0.1:9001/v1 (OpenAI-style, streams an obviously fake canary)
  - http://127.0.0.1:9002/v1 (Ollama-style fast path, no canary)
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import time

import orjson
import uvicorn
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import Response, StreamingResponse
from starlette.routing import Route

# Obviously fake canary for local redaction demonstration. Not a credential.
DEMO_CANARY = "sk-demo-not-a-real-secret-0000"


def make_app(name: str, *, chunk_delay: float, include_canary: bool) -> Starlette:
    async def models(request: Request) -> Response:
        payload = {
            "object": "list",
            "data": [
                {
                    "id": "mock-chat",
                    "object": "model",
                    "created": 0,
                    "owned_by": name,
                }
            ],
            "first_id": "mock-chat",
            "last_id": "mock-chat",
            "has_more": False,
        }
        return Response(orjson.dumps(payload), media_type="application/json")

    async def chat_completions(request: Request) -> Response:
        body = await request.json()
        model = body.get("model", "mock-chat")
        created = int(time.time())
        if not body.get("stream"):
            content = f"Hello from the {name} mock upstream (model: {model})."
            payload = {
                "id": "chatcmpl-mock",
                "object": "chat.completion",
                "created": created,
                "model": model,
                "choices": [
                    {
                        "index": 0,
                        "message": {"role": "assistant", "content": content},
                        "finish_reason": "stop",
                    }
                ],
            }
            return Response(orjson.dumps(payload), media_type="application/json")

        text = f"Hello from the {name} mock upstream (model: {model}). "
        if include_canary:
            text += f"Redaction demo: {DEMO_CANARY} should be replaced by the gateway."
        else:
            text += "This route uses the fast path with no chunk hooks."
        pieces = [text[index : index + 12] for index in range(0, len(text), 12)]

        async def generate():
            for piece in pieces:
                payload = {
                    "id": "chatcmpl-mock",
                    "object": "chat.completion.chunk",
                    "created": created,
                    "model": model,
                    "choices": [
                        {
                            "index": 0,
                            "delta": {"content": piece},
                            "finish_reason": None,
                        }
                    ],
                }
                yield b"data: " + orjson.dumps(payload) + b"\n\n"
                await asyncio.sleep(chunk_delay)
            yield b"data: [DONE]\n\n"

        return StreamingResponse(generate(), media_type="text/event-stream")

    return Starlette(
        routes=[
            Route("/v1/models", models, methods=["GET"]),
            Route("/v1/chat/completions", chat_completions, methods=["POST"]),
        ]
    )


async def run(args: argparse.Namespace) -> None:
    specs = [
        ("openai", args.openai_port, True),
        ("ollama", args.ollama_port, False),
    ]
    servers: list[uvicorn.Server] = []
    for name, port, include_canary in specs:
        app = make_app(name, chunk_delay=args.chunk_delay, include_canary=include_canary)
        config = uvicorn.Config(
            app,
            host=args.host,
            port=port,
            http="h11",
            loop="asyncio",
            ws="none",
            lifespan="off",
            log_level="warning",
            access_log=False,
        )
        servers.append(uvicorn.Server(config))
        print(f"mock {name} upstream: http://{args.host}:{port}/v1", flush=True)
    tasks = [asyncio.create_task(server.serve()) for server in servers]
    try:
        await asyncio.gather(*tasks)
    finally:
        for server in servers:
            server.should_exit = True
        await asyncio.gather(*tasks, return_exceptions=True)


def main() -> None:
    parser = argparse.ArgumentParser(description="Run local demo mock upstreams.")
    parser.add_argument("--host", default="127.0.0.1", help="Bind address (loopback recommended).")
    parser.add_argument("--openai-port", type=int, default=9001)
    parser.add_argument("--ollama-port", type=int, default=9002)
    parser.add_argument("--chunk-delay", type=float, default=0.08)
    args = parser.parse_args()
    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(run(args))


if __name__ == "__main__":
    main()
