"""Unit tests for the incremental WHATWG SSE parser and serializer."""

from __future__ import annotations

import pytest

from koality_gateway.sse import (
    SSEComment,
    SSEEvent,
    SSEParser,
    encode_comment,
    encode_event,
)


def feed_all(chunks: list[bytes]) -> tuple[list[object], SSEParser]:
    parser = SSEParser()
    items: list[object] = []
    for chunk in chunks:
        items.extend(parser.feed(chunk))
    items.extend(parser.finish())
    return items, parser


def test_basic_event_and_done_passthrough() -> None:
    parser = SSEParser()
    items = parser.feed(b"data: hello\n\ndata: [DONE]\n\n")
    assert items == [SSEEvent(data="hello"), SSEEvent(data="[DONE]")]
    assert parser.finish() == []


def test_single_leading_bom_stripped_even_when_split_across_chunks() -> None:
    parser = SSEParser()
    assert parser.feed(b"\xef") == []
    assert parser.feed(b"\xbb") == []
    assert parser.feed(b"\xbf") == []
    assert parser.feed(b"data: first\n\n") == [SSEEvent(data="first")]
    # A second BOM is not stripped: it becomes part of the field name and is ignored.
    assert parser.feed(b"\xef\xbb\xbfdata: ignored\n\n") == []
    assert parser.finish() == []


def test_mid_stream_bom_is_not_stripped() -> None:
    parser = SSEParser()
    items = parser.feed("data: a\ufeffb\n\n".encode())
    assert items == [SSEEvent(data="a\ufeffb")]


def test_crlf_cr_and_lf_terminators() -> None:
    items, _ = feed_all([b"data: crlf\r\n\r\ndata: cr\r\rdata: lf\n\n"])
    assert items == [
        SSEEvent(data="crlf"),
        SSEEvent(data="cr"),
        SSEEvent(data="lf"),
    ]


def test_cr_at_chunk_boundary_followed_by_lf_is_one_terminator() -> None:
    parser = SSEParser()
    # CRLF split across chunks: the CR ends "data: one", and the LF that opens
    # the next chunk must be consumed as part of that terminator, not as a
    # second line ending (which would dispatch early or create an extra line).
    assert parser.feed(b"data: one\r") == []
    assert parser.feed(b"\n\r\n") == [SSEEvent(data="one")]
    assert parser.feed(b"data: two\r") == []
    assert parser.feed(b"\n\r\n") == [SSEEvent(data="two")]
    assert parser.feed(b"data: three\n") == []
    assert parser.feed(b"\n") == [SSEEvent(data="three")]
    assert parser.finish() == []


def test_cr_followed_by_non_lf_still_terminates_line() -> None:
    # The first CR terminates "data: a" even though the next character is not
    # LF, so the second field becomes a multi-line data continuation.
    items, _ = feed_all([b"data: a\rdata: b\r\r"])
    assert items == [SSEEvent(data="a\nb")]


def test_comments_are_emitted_and_do_not_dispatch() -> None:
    items, _ = feed_all([b": keep-alive\n\n:ping\ndata: value\n\n"])
    assert items == [
        SSEComment(text=" keep-alive"),
        SSEComment(text="ping"),
        SSEEvent(data="value"),
    ]


def test_field_split_on_first_colon_and_at_most_one_leading_space_stripped() -> None:
    items, _ = feed_all(
        [
            b"data:  two spaces\n\n",
            b"data:a:b\n\n",
            b"data:no-space\n\n",
            b"data: \n\n",
        ]
    )
    assert items == [
        SSEEvent(data=" two spaces"),
        SSEEvent(data="a:b"),
        SSEEvent(data="no-space"),
        SSEEvent(data=""),
    ]


def test_field_without_colon_has_empty_value() -> None:
    items, _ = feed_all([b"data\n\n"])
    assert items == [SSEEvent(data="")]


def test_multi_line_data_is_joined_with_newline() -> None:
    items, _ = feed_all([b"data: line1\ndata: line2\ndata:\n\n"])
    assert items == [SSEEvent(data="line1\nline2\n")]


def test_event_id_retry_and_event_type_fields() -> None:
    items, _ = feed_all([b"event: message\nid: 7\nretry: 1500\ndata: hi\n\ndata: next\n\n"])
    assert items == [
        SSEEvent(data="hi", event="message", id="7", retry=1500),
        SSEEvent(data="next", id="7"),
    ]


def test_unknown_fields_and_nul_id_are_ignored() -> None:
    items, _ = feed_all([b"foo: bar\nid: a\x00b\nretry: nope\ndata: x\n\n"])
    assert items == [SSEEvent(data="x")]


def test_incomplete_trailing_event_is_discarded_at_eof() -> None:
    parser = SSEParser()
    assert parser.feed(b"data: complete\n\ndata: partial") == [SSEEvent(data="complete")]
    assert parser.finish() == []
    parser = SSEParser()
    assert parser.feed(b"data: never-dispatched") == []
    assert parser.finish() == []
    assert parser.pending_data is False


def test_multibyte_utf8_split_at_every_byte() -> None:
    raw = "data: héllo €\n\n".encode()
    parser = SSEParser()
    items = []
    for index in range(len(raw)):
        items.extend(parser.feed(raw[index : index + 1]))
    assert items == [SSEEvent(data="héllo €")]


def test_invalid_utf8_is_replaced_not_raised() -> None:
    items, _ = feed_all([b"data: a\xffb\n\n"])
    assert items == [SSEEvent(data="a\ufffdb")]


def test_feed_after_finish_raises() -> None:
    parser = SSEParser()
    parser.finish()
    with pytest.raises(RuntimeError):
        parser.feed(b"data: x\n\n")


def test_encode_roundtrip_event_and_comment() -> None:
    event = SSEEvent(data="line1\nline2", event="message", id="9", retry=500)
    encoded = encode_event(event)
    parser = SSEParser()
    assert parser.feed(encoded) == [event]
    comment = SSEComment(text=" ping")
    assert encode_comment(comment) == b": ping\n\n"
    assert SSEParser().feed(encode_comment(comment)) == [comment]
