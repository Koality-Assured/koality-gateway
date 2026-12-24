"""Unit tests for header sanitization and credential injection."""

from __future__ import annotations

import pytest

from koality_gateway.headers import (
    MissingCredentialError,
    get_header,
    headers_to_dict,
    headers_to_raw_pairs,
    inject_upstream_headers,
    resolve_api_key,
    sanitize_request_headers,
    sanitize_response_headers,
    with_replaced_header,
)


def test_fixed_hop_by_hop_headers_are_stripped() -> None:
    raw = [
        (b"connection", b"close"),
        (b"keep-alive", b"timeout=5"),
        (b"proxy-connection", b"keep-alive"),
        (b"te", b"trailers"),
        (b"trailer", b"x-trailer"),
        (b"transfer-encoding", b"chunked"),
        (b"upgrade", b"websocket"),
        (b"proxy-authenticate", b"Basic"),
        (b"proxy-authorization", b"Basic abc"),
        (b"x-keep", b"yes"),
    ]
    sanitized = sanitize_request_headers(raw)
    assert sanitized == [("x-keep", "yes")]


def test_connection_listed_headers_stripped_case_insensitively() -> None:
    raw = [
        (b"Connection", b"keep-alive, X-Smuggle"),
        (b"connection", b" X-OTHER , x-another , "),
        (b"X-Smuggle", b"1"),
        (b"x-other", b"2"),
        (b"x-another", b"3"),
        (b"x-keep", b"4"),
    ]
    sanitized = sanitize_request_headers(raw)
    assert sanitized == [("x-keep", "4")]


def test_connection_authorization_and_x_api_key_smuggling() -> None:
    raw = [
        (b"connection", b"Authorization, X-Api-Key, x-smuggle"),
        (b"authorization", b"Bearer client-secret"),
        (b"x-api-key", b"client-key"),
        (b"x-goog-api-key", b"client-google"),
        (b"x-smuggle", b"leak"),
        (b"x-custom", b"value"),
    ]
    sanitized = sanitize_request_headers(raw)
    assert all(
        name not in {"authorization", "x-api-key", "x-goog-api-key", "x-smuggle", "connection"}
        for name, _ in sanitized
    )
    outbound = inject_upstream_headers(sanitized, api_key="upstream-secret")
    auth_values = [value for name, value in outbound if name == "authorization"]
    assert auth_values == ["Bearer upstream-secret"]
    assert len(auth_values) == 1
    assert ("accept-encoding", "identity") in outbound
    assert ("x-custom", "value") in outbound


def test_inbound_credentials_stripped_even_without_connection_header() -> None:
    raw = [
        (b"authorization", b"Bearer client-secret"),
        (b"x-api-key", b"client-key"),
        (b"x-goog-api-key", b"client-google"),
        (b"x-ok", b"1"),
    ]
    assert sanitize_request_headers(raw) == [("x-ok", "1")]
    outbound = inject_upstream_headers(sanitize_request_headers(raw), api_key=None)
    assert not any(name == "authorization" for name, _ in outbound)
    assert ("accept-encoding", "identity") in outbound


def test_request_framing_headers_dropped_and_host_recomputed() -> None:
    raw = [
        (b"host", b"127.0.0.1:8080"),
        (b"content-length", b"123"),
        (b"accept-encoding", b"gzip, br"),
        (b"content-type", b"application/json"),
    ]
    assert sanitize_request_headers(raw) == [("content-type", "application/json")]


def test_response_headers_sanitized_and_connection_listed_removed() -> None:
    raw = [
        ("connection", "x-secret-hop, close"),
        ("x-secret-hop", "drop"),
        ("content-length", "42"),
        ("transfer-encoding", "chunked"),
        ("content-encoding", "gzip"),
        ("content-type", "text/event-stream"),
        ("x-visible", "yes"),
    ]
    sanitized = sanitize_response_headers(raw)
    assert sanitized == [
        ("content-type", "text/event-stream"),
        ("x-visible", "yes"),
    ]


def test_response_header_pairs_preserve_repeated_fields_and_raw_encoding() -> None:
    raw = [
        ("set-cookie", "session=one; Path=/; Expires=Wed, 21 Oct 2026 07:28:00 GMT"),
        ("Set-Cookie", "theme=dark; HttpOnly"),
        ("connection", "x-secret-hop"),
        ("x-secret-hop", "drop"),
        ("content-length", "42"),
        ("transfer-encoding", "chunked"),
        ("content-encoding", "gzip"),
        ("content-type", "application/json"),
        ("x-visible", "yes"),
    ]
    sanitized = sanitize_response_headers(raw)
    assert sanitized == [
        ("set-cookie", "session=one; Path=/; Expires=Wed, 21 Oct 2026 07:28:00 GMT"),
        ("set-cookie", "theme=dark; HttpOnly"),
        ("content-type", "application/json"),
        ("x-visible", "yes"),
    ]
    assert headers_to_raw_pairs(sanitized) == [
        (b"set-cookie", b"session=one; Path=/; Expires=Wed, 21 Oct 2026 07:28:00 GMT"),
        (b"set-cookie", b"theme=dark; HttpOnly"),
        (b"content-type", b"application/json"),
        (b"x-visible", b"yes"),
    ]


def test_header_helpers() -> None:
    headers = [("content-type", "text/event-stream"), ("x-test", "a")]
    assert get_header(headers, "Content-Type") == "text/event-stream"
    assert get_header(headers, "missing") is None
    replaced = with_replaced_header(headers, "Content-Type", "application/json")
    assert get_header(replaced, "content-type") == "application/json"
    assert headers_to_dict(headers) == {
        "content-type": "text/event-stream",
        "x-test": "a",
    }


def test_resolve_api_key_reads_environment_only_at_boundary() -> None:
    assert resolve_api_key(None, {}) is None
    assert resolve_api_key("MOCK_KEY", {"MOCK_KEY": "value"}) == "value"
    with pytest.raises(MissingCredentialError) as excinfo:
        resolve_api_key("MOCK_KEY", {})
    assert "MOCK_KEY" in str(excinfo.value)
    with pytest.raises(MissingCredentialError):
        resolve_api_key("MOCK_KEY", {"MOCK_KEY": ""})
