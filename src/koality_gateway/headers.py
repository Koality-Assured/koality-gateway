"""RFC 9110 header sanitization and outbound credential injection."""

from __future__ import annotations

from collections.abc import Iterable, Mapping

# Fixed connection-scoped names. RFC 9110 section 7.6.1 requires stripping
# names listed in Connection; this set is a safe superset that also drops
# proxy-scoped credentials.
HOP_BY_HOP_HEADERS = frozenset(
    {
        "connection",
        "keep-alive",
        "proxy-connection",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
        "proxy-authenticate",
        "proxy-authorization",
    }
)

CLIENT_CREDENTIAL_HEADERS = frozenset({"authorization", "x-api-key", "x-goog-api-key"})

# Inbound request fields that are either client credentials, framing fields
# recomputed by the HTTP client, or encoding negotiation we override so that
# ``aiter_bytes()`` passthrough is not silently decoded from a compressed body.
REQUEST_STRIP_HEADERS = (
    HOP_BY_HOP_HEADERS
    | CLIENT_CREDENTIAL_HEADERS
    | frozenset({"host", "content-length", "accept-encoding"})
)

# Upstream response framing headers. ``content-encoding`` is dropped because the
# upstream client decodes content; ``content-length`` and ``transfer-encoding``
# are dropped because the gateway re-frames the response.
RESPONSE_STRIP_HEADERS = HOP_BY_HOP_HEADERS | frozenset(
    {"content-length", "transfer-encoding", "content-encoding"}
)


def _decode(value: bytes | str) -> str:
    if isinstance(value, bytes):
        return value.decode("latin-1")
    return value


def _connection_tokens(pairs: Iterable[tuple[str, str]]) -> set[str]:
    tokens: set[str] = set()
    for name, value in pairs:
        if name.lower() != "connection":
            continue
        for token in value.split(","):
            token = token.strip().lower()
            if token:
                tokens.add(token)
    return tokens


def sanitize_pairs(
    pairs: Iterable[tuple[bytes | str, bytes | str]],
    *,
    drop: frozenset[str],
) -> list[tuple[str, str]]:
    """Strip fixed and Connection-listed header names case-insensitively."""
    normalized = [(_decode(name).lower(), _decode(value)) for name, value in pairs]
    blocked = set(drop) | _connection_tokens(normalized)
    return [(name, value) for name, value in normalized if name not in blocked]


def sanitize_request_headers(
    raw_headers: Iterable[tuple[bytes | str, bytes | str]],
) -> list[tuple[str, str]]:
    """Sanitize inbound request headers before hooks and credential injection.

    Client credentials (``authorization``, ``x-api-key``, ``x-goog-api-key``)
    are always removed here, so inbound client keys never reach an upstream.
    """
    return sanitize_pairs(raw_headers, drop=REQUEST_STRIP_HEADERS)


def inject_upstream_headers(
    sanitized_headers: list[tuple[str, str]],
    *,
    api_key: str | None,
) -> list[tuple[str, str]]:
    """Finalize outbound headers at the upstream boundary.

    Must run after sanitization and after any ``on_request_headers`` hook.
    Never log the returned header values.
    """
    headers = list(sanitized_headers)
    headers.append(("accept-encoding", "identity"))
    if api_key is not None:
        headers.append(("authorization", f"Bearer {api_key}"))
    return headers


def sanitize_response_headers(
    upstream_headers: Iterable[tuple[bytes | str, bytes | str]],
) -> list[tuple[str, str]]:
    """Sanitize upstream response headers before returning them downstream."""
    return sanitize_pairs(upstream_headers, drop=RESPONSE_STRIP_HEADERS)


def headers_to_dict(headers: Iterable[tuple[str, str]]) -> dict[str, str]:
    """Collapse a sanitized header list into a single-value mapping."""
    result: dict[str, str] = {}
    for name, value in headers:
        result[name] = value
    return result


def headers_to_raw_pairs(
    headers: Iterable[tuple[str, str]],
) -> list[tuple[bytes, bytes]]:
    """Encode ordered header pairs, preserving repeated field names."""
    return [(name.lower().encode("latin-1"), value.encode("latin-1")) for name, value in headers]


def get_header(headers: Iterable[tuple[str, str]], name: str) -> str | None:
    target = name.lower()
    for header_name, value in headers:
        if header_name.lower() == target:
            return value
    return None


def with_replaced_header(
    headers: Iterable[tuple[str, str]],
    name: str,
    value: str,
) -> list[tuple[str, str]]:
    target = name.lower()
    result = [(k, v) for k, v in headers if k.lower() != target]
    result.append((target, value))
    return result


def resolve_api_key(
    api_key_env: str | None,
    env: Mapping[str, str],
) -> str | None:
    """Resolve an upstream credential from the environment at outbound time.

    Raises ``MissingCredentialError`` when a configured environment variable is
    absent or empty. The exception never contains the secret value.
    """
    if api_key_env is None:
        return None
    value = env.get(api_key_env)
    if not value:
        raise MissingCredentialError(api_key_env)
    return value


class MissingCredentialError(RuntimeError):
    def __init__(self, env_name: str) -> None:
        super().__init__(f"upstream credential environment variable {env_name} is not set")
        self.env_name = env_name
