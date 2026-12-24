"""Deterministic longest-prefix model routing helpers."""

from __future__ import annotations

from collections.abc import Sequence

from .config import RouteConfig


def select_route(routes: Sequence[RouteConfig], model: str) -> RouteConfig | None:
    """Return the route with the longest prefix matching ``model``.

    Ties (equal-length prefixes) are rejected by config validation, but if two
    routes somehow share a prefix the first configured route wins.
    """
    best: RouteConfig | None = None
    for route in routes:
        if model.startswith(route.prefix):
            if best is None or len(route.prefix) > len(best.prefix):
                best = route
    return best


def strip_model_prefix(model: str, route: RouteConfig) -> str:
    if not route.strip_prefix or not route.prefix:
        return model
    if not model.startswith(route.prefix):
        return model
    return model[len(route.prefix) :]


def build_upstream_url(base_url: str, endpoint: str, query: str = "") -> str:
    """Join a configured base URL and an endpoint path below ``/v1``."""
    url = f"{base_url.rstrip('/')}/{endpoint.lstrip('/')}"
    if query:
        url = f"{url}?{query}"
    return url
