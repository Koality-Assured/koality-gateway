"""Incremental WHATWG Server-Sent Events parser and serializer.

Implements the event stream interpretation rules from the WHATWG HTML Living
Standard (server-sent events): incremental UTF-8 decoding, a single leading BOM
strip, CRLF/CR/LF line terminators including a CR/LF split across chunks,
comment lines, field splitting on the first colon, at most one leading space
removed from field values, multi-line ``data:`` joined with ``\\n``, dispatch on
a blank line, and discarding an incomplete trailing event at EOF.
"""

from __future__ import annotations

import codecs
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class SSEEvent:
    data: str
    event: str | None = None
    id: str | None = None
    retry: int | None = None


@dataclass(frozen=True, slots=True)
class SSEComment:
    text: str


SSEItem = SSEEvent | SSEComment


class SSEParser:
    def __init__(self) -> None:
        self._decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
        self._at_stream_start = True
        self._line: list[str] = []
        self._skip_lf = False
        self._data_lines: list[str] = []
        self._event_type: str | None = None
        self._last_event_id: str | None = None
        self._retry: int | None = None
        self._finished = False

    @property
    def pending_data(self) -> bool:
        """True when a partial line or event is buffered and not yet dispatched."""
        return bool(self._line or self._data_lines or self._event_type is not None)

    def feed(self, chunk: bytes) -> list[SSEItem]:
        if self._finished:
            raise RuntimeError("SSEParser.feed() called after finish()")
        if not chunk:
            return []
        text = self._decoder.decode(chunk, final=False)
        return self._feed_text(text)

    def _feed_text(self, text: str) -> list[SSEItem]:
        if not text:
            return []
        if self._at_stream_start:
            self._at_stream_start = False
            if text.startswith("\ufeff"):
                text = text[1:]
                if not text:
                    return []
        items: list[SSEItem] = []
        for char in text:
            if char == "\r":
                self._process_line(items)
                self._skip_lf = True
            elif char == "\n":
                if self._skip_lf:
                    self._skip_lf = False
                else:
                    self._process_line(items)
            else:
                self._skip_lf = False
                self._line.append(char)
        return items

    def finish(self) -> list[SSEItem]:
        """Finish the stream. An incomplete trailing line/event is discarded."""
        if self._finished:
            return []
        self._finished = True
        self._decoder.decode(b"", final=True)
        self._line.clear()
        self._data_lines.clear()
        self._event_type = None
        self._retry = None
        return []

    def _process_line(self, items: list[SSEItem]) -> None:
        line = "".join(self._line)
        self._line.clear()
        if line == "":
            self._dispatch(items)
            return
        if line.startswith(":"):
            items.append(SSEComment(line[1:]))
            return
        if ":" in line:
            field, value = line.split(":", 1)
            if value.startswith(" "):
                value = value[1:]
        else:
            field, value = line, ""
        if field == "data":
            self._data_lines.append(value)
        elif field == "event":
            self._event_type = value
        elif field == "id":
            if "\x00" not in value:
                self._last_event_id = value
        elif field == "retry":
            if value.isascii() and value.isdigit():
                self._retry = int(value)
        # Unknown fields are ignored.

    def _dispatch(self, items: list[SSEItem]) -> None:
        if not self._data_lines:
            self._event_type = None
            self._retry = None
            return
        items.append(
            SSEEvent(
                data="\n".join(self._data_lines),
                event=self._event_type,
                id=self._last_event_id,
                retry=self._retry,
            )
        )
        self._data_lines.clear()
        self._event_type = None
        self._retry = None


def encode_event(event: SSEEvent) -> bytes:
    lines: list[str] = []
    if event.event is not None:
        lines.append(f"event: {event.event}")
    if event.id is not None:
        lines.append(f"id: {event.id}")
    if event.retry is not None:
        lines.append(f"retry: {event.retry}")
    for data_line in event.data.split("\n"):
        lines.append(f"data: {data_line}")
    return ("\n".join(lines) + "\n\n").encode("utf-8")


def encode_comment(comment: SSEComment) -> bytes:
    return (":" + comment.text + "\n\n").encode("utf-8")


def encode_item(item: SSEItem) -> bytes:
    if isinstance(item, SSEEvent):
        return encode_event(item)
    return encode_comment(item)
