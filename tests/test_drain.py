"""Simulated handle_exit drain test and POSIX real-SIGTERM subprocess drain test."""

from __future__ import annotations

import json
import os
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path

import httpx2
import pytest

from .support.builders import make_config, route, target
from .support.mock_upstream import MockUpstream, sse_data
from .support.servers import start_gateway_thread, start_upstream_thread

REPO_ROOT = Path(__file__).resolve().parents[1]


def drain_chunks(count: int = 8) -> list[bytes]:
    return [sse_data(f"chunk-{index}") for index in range(count)] + [b"data: [DONE]\n\n"]


def free_port() -> int:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])
    finally:
        sock.close()


def test_simulated_handle_exit_drains_inflight_sse_and_shuts_down_lifespan_after_stream() -> None:
    mock = MockUpstream()
    chunks = drain_chunks()
    behavior: dict[str, object] = {"chunks": chunks, "chunk_delay": 0.03}
    mock.queue_chat(behavior)
    upstream_thread, upstream_url = start_upstream_thread(mock)
    config = make_config(
        [route("openai", "openai/", [target(f"{upstream_url}/v1")])],
        timeout_lame_duck=1,
        timeout_graceful_shutdown=5,
        upstream={"timeout": {"connect": 2.0, "write": 2.0, "pool": 2.0, "read": 5.0}},
    )
    gateway_thread, app, server, gateway_url = start_gateway_thread(config)
    expected = b"".join(chunks)
    client = httpx2.Client(timeout=httpx2.Timeout(10.0), trust_env=False)
    try:
        assert client.get(f"{gateway_url}/livez").status_code == 200
        assert client.get(f"{gateway_url}/readyz").status_code == 200
        with client.stream(
            "POST",
            f"{gateway_url}/v1/chat/completions",
            json={"model": "openai/mock-chat", "stream": True, "messages": []},
        ) as response:
            assert response.status_code == 200
            iterator = response.iter_bytes()
            first = next(iterator)
            assert first
            assert app.state.ready is True
            # Simulated SIGTERM: GatewayServer.handle_exit flips readiness before
            # delegating to Uvicorn's drain logic.
            server.handle_exit(signal.SIGTERM, None)
            assert app.state.ready is False
            ready = client.get(f"{gateway_url}/readyz")
            live = client.get(f"{gateway_url}/livez")
            assert ready.status_code == 503
            assert ready.json() == {"status": "not_ready"}
            assert live.status_code == 200
            assert live.json() == {"status": "alive"}
            # Lifespan shutdown must not have started while the stream is in flight.
            state = app.state.gateway
            assert state.shutdown_started_at is None
            assert state.client is not None and not state.client.is_closed
            remainder = b"".join(iterator)
        body = first + remainder
        assert body == expected
        gateway_thread.stop(timeout=10)
        assert gateway_thread.error is None
        state = app.state.gateway
        assert state.shutdown_started_at is not None
        assert state.closed_at is not None
        assert state.closed_at >= state.shutdown_started_at
        assert state.client is not None and state.client.is_closed
        completed_at = behavior.get("completed_at")
        assert isinstance(completed_at, float)
        assert state.shutdown_started_at >= completed_at
    finally:
        client.close()
        if gateway_thread.thread.is_alive():
            server.force_exit = True
            server.should_exit = True
            gateway_thread.thread.join(5)
        if upstream_thread.thread.is_alive():
            upstream_thread.stop(timeout=5)


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX SIGTERM semantics only")
def test_real_sigterm_subprocess_drains_inflight_sse(tmp_path: Path) -> None:
    mock = MockUpstream()
    chunks = drain_chunks()
    behavior: dict[str, object] = {"chunks": chunks, "chunk_delay": 0.03}
    mock.queue_chat(behavior)
    upstream_thread, upstream_url = start_upstream_thread(mock)
    port = free_port()
    config = {
        "host": "127.0.0.1",
        "port": port,
        "timeout_lame_duck": 1,
        "timeout_graceful_shutdown": 10,
        "log_level": "warning",
        "access_log": False,
        "upstream": {"timeout": {"connect": 2.0, "write": 2.0, "pool": 2.0, "read": 5.0}},
        "models": {"mode": "synthesize", "models": []},
        "routes": [
            route("openai", "openai/", [target(f"{upstream_url}/v1")]),
        ],
    }
    config_path = tmp_path / "gateway.json"
    config_path.write_text(json.dumps(config), encoding="utf-8")
    env = dict(os.environ)
    env["PYTHONUNBUFFERED"] = "1"
    env.pop("KOALITY_GATEWAY_CONFIG", None)
    process = subprocess.Popen(
        [sys.executable, "-m", "koality_gateway", "serve", "--config", str(config_path)],
        cwd=str(REPO_ROOT),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    base_url = f"http://127.0.0.1:{port}"
    expected = b"".join(chunks)
    client = httpx2.Client(timeout=httpx2.Timeout(10.0), trust_env=False)
    try:
        deadline = time.monotonic() + 10.0
        live = None
        while time.monotonic() < deadline:
            if process.poll() is not None:
                out, err = process.communicate(timeout=2)
                raise AssertionError(f"gateway exited early ({process.returncode})\n{out}\n{err}")
            try:
                live = client.get(f"{base_url}/livez", timeout=1.0)
                if live.status_code == 200:
                    break
            except httpx2.HTTPError:
                pass
            time.sleep(0.05)
        assert live is not None and live.status_code == 200
        assert client.get(f"{base_url}/readyz", timeout=2.0).status_code == 200

        with client.stream(
            "POST",
            f"{base_url}/v1/chat/completions",
            json={"model": "openai/mock-chat", "stream": True, "messages": []},
        ) as response:
            assert response.status_code == 200
            iterator = response.iter_bytes()
            first = next(iterator)
            assert first
            process.send_signal(signal.SIGTERM)

            ready_status = None
            ready_deadline = time.monotonic() + 3.0
            while time.monotonic() < ready_deadline:
                ready = client.get(f"{base_url}/readyz", timeout=1.0)
                ready_status = ready.status_code
                if ready_status == 503:
                    break
                time.sleep(0.02)
            assert ready_status == 503
            assert ready.json() == {"status": "not_ready"}
            assert client.get(f"{base_url}/livez", timeout=1.0).status_code == 200
            remainder = b"".join(iterator)
        body = first + remainder
        assert body == expected
        process.wait(timeout=10)
        out, err = process.communicate(timeout=2)
        assert process.returncode in (0, -signal.SIGTERM), (
            f"unexpected exit code {process.returncode}\n{out}\n{err}"
        )
        completed_at = behavior.get("completed_at")
        assert isinstance(completed_at, float)
    finally:
        client.close()
        if process.poll() is None:
            process.kill()
            process.communicate(timeout=5)
        if upstream_thread.thread.is_alive():
            upstream_thread.stop(timeout=5)
