"""Static checks for the container image, compose hardening, and CI workflow.

Docker is not required on the test host; these tests guard static invariants.
Runtime container smoke runs in CI where Docker is available.
"""

from __future__ import annotations

from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]


def test_dockerfile_is_multistage_pinned_and_hardened() -> None:
    text = (REPO_ROOT / "Dockerfile").read_text(encoding="utf-8")
    assert "ghcr.io/astral-sh/uv:0.14.0" in text
    assert "FROM python:3.14-slim AS builder" in text
    assert "FROM python:3.14-slim AS runtime" in text
    assert "ca-certificates" in text
    assert "UV_COMPILE_BYTECODE=1" in text
    assert "UV_LINK_MODE=copy" in text
    assert "PYTHONDONTWRITEBYTECODE=1" in text
    assert "uv sync --frozen --no-install-project --no-dev" in text
    assert "uv sync --frozen --no-dev" in text
    assert "USER 10001:2000" in text
    assert "--uid 10001 --gid 2000" in text
    assert 'ENTRYPOINT ["koality-gateway"]' in text
    assert "HEALTHCHECK" in text
    assert "http://127.0.0.1:8080/livez" in text
    # The runtime stage must not contain uv or dev tools.
    runtime = text.split("FROM python:3.14-slim AS runtime", 1)[1]
    assert "uv sync" not in runtime
    assert "pytest" not in runtime


def test_compose_is_hardened_and_bound_to_loopback_publish() -> None:
    text = (REPO_ROOT / "compose.yaml").read_text(encoding="utf-8")
    assert "read_only: true" in text
    assert "/tmp:rw,noexec,nosuid,size=64m" in text
    assert "- ALL" in text
    assert "no-new-privileges:true" in text
    assert 'user: "10001:2000"' in text
    assert '"127.0.0.1:8080:8080"' in text
    assert "--allow-unauthenticated-non-loopback" in text
    assert "--host" in text and "0.0.0.0" in text
    assert "stop_grace_period: 60s" in text
    assert "/livez" in text


def test_ci_workflow_runs_lint_tests_and_container_smoke() -> None:
    text = (REPO_ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert "ubuntu-latest" in text
    assert "windows-latest" in text
    assert "uv sync --frozen" in text
    assert "uv run --frozen ruff check" in text
    assert "uv run --frozen pytest" in text
    assert "docker build" in text
    assert "--read-only" in text
    assert "--cap-drop ALL" in text
    assert "--security-opt no-new-privileges:true" in text
    assert "--user 10001:2000" in text
    assert "/livez" in text
    assert "10001 2000" in text
