"""Witchat headless public-mesh v1 newline-delimited JSON protocol.

This module is the adapter's single owner of the wire contract documented
in the pinned Witchat checkout (``docs/HEADLESS.md`` at the revision
recorded in ``docs/BACKEND.md``). It is pure: no I/O, no asyncio, no
process ownership — :mod:`~medre.adapters.bitchat.transport` drives the
subprocess and uses these helpers at the byte boundary.

Every line in both directions is one JSON object with a ``"v"`` field.
Protocol version 1. Unknown types, missing or wrong ``v``, malformed
JSON, invalid UTF-8, and oversized lines are refused here as
:class:`BitchatProtocolError` — the backend answers refused input with an
``error`` event and never crashes on bad input, and the adapter mirrors
that honesty by never guessing an unknown frame's meaning.

Send-result states (closed vocabulary from the contract):

=====================  =====================================================
state                  meaning
=====================  =====================================================
``queued``             admitted to the outbound lane; nothing proved yet
``sent_local``         every frame completed a local write or notify on at
                       least one common link generation; ``links`` gives
                       the link IDs
``partial``            some frames completed or may have been written with
                       no common link generation confirmed for all of them
``uncertain``          shutdown or writer failure prevented a terminal BLE
                       result
``no_link``            no link writer took any frame
``no_radio``           no radio attached at all
``overflow``           all 16 send slots in use or the outbound queue full
``too_large``          body over 32 KiB; not admitted
``invalid``            empty body; not admitted
=====================  =====================================================
"""

from __future__ import annotations

import base64
import binascii
import json
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any
from uuid import uuid4

from medre.adapters.bitchat.errors import BitchatProtocolError
from medre.adapters.bitchat.identity import (
    message_key_matches,
    parse_file_key,
    parse_message_key,
)
from medre.adapters.bitchat.limits import (
    MAX_FILE_STDIN_LINE_BYTES,
    MAX_STDIN_LINE_BYTES,
    MAX_STDOUT_LINE_BYTES,
    PROTOCOL_VERSION,
    PUBLIC_FILE_BYTES,
)

__all__ = [
    "ADMISSION_REFUSED_STATES",
    "GOODBYE_REASONS",
    "HelloInfo",
    "FileEvent",
    "MESSAGE_PROVENANCE_VALUES",
    "MessageEvent",
    "ParsedBackendFrame",
    "PROVENANCE_GOSSIP",
    "PROVENANCE_LIVE",
    "RadioState",
    "SEND_RESULT_STATES",
    "SendResult",
    "TERMINAL_SEND_STATES",
    "Goodbye",
    "ErrorEvent",
    "encode_radio_state_request",
    "encode_send_public",
    "encode_send_public_file",
    "encode_shutdown",
    "parse_line",
]

PROVENANCE_LIVE = "live"
PROVENANCE_GOSSIP = "gossip"
MESSAGE_PROVENANCE_VALUES = (PROVENANCE_LIVE, PROVENANCE_GOSSIP)

#: States that end one send. ``queued`` is deliberately absent: it is an
#: intermediate admission fact, never a terminal result.
TERMINAL_SEND_STATES = frozenset(
    {
        "sent_local",
        "partial",
        "uncertain",
        "no_link",
        "no_radio",
        "overflow",
        "too_large",
        "invalid",
    }
)

#: States where the backend refused admission outright — the send never
#: entered the outbound lane, so no message key is carried.
ADMISSION_REFUSED_STATES = frozenset({"overflow", "too_large", "invalid"})

SEND_RESULT_STATES = frozenset(TERMINAL_SEND_STATES | {"queued"})

GOODBYE_REASONS = frozenset(
    {"eof", "requested", "interrupt", "input_failed", "output_failed"}
)


# ---------------------------------------------------------------------------
# Backend frames (stdout)
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class HelloInfo:
    """First backend line: protocol, node identity, and mode."""

    protocol: int
    app_version: str | None
    peer_id: str
    nickname: str | None
    identity_path: str | None
    advertise: bool | None
    public_file_max_bytes: int | None = None


@dataclass(frozen=True, slots=True)
class RadioState:
    """Honest radio readiness snapshot.

    ``ready`` distinguishes a working idle radio from a controller or
    registration failure; ``reason`` carries the current status or failure
    detail. ``advertising_error`` survives scan recovery, per the contract.
    """

    ready: bool
    reason: str | None
    advertising: bool | None
    advertising_error: str | None
    links: int
    link_ids: tuple[str, ...]
    neighbors: int
    stats: dict[str, int] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class MessageEvent:
    """One public text received.

    ``key`` is the backend's stable native key; ``provenance`` is ``gossip``
    when the packet or any reassembled fragment carried the replay marker,
    ``live`` otherwise; ``verified`` is ``True``/``False`` when the
    authorship check ran and ``None`` when the router had no verified peer
    key.
    """

    key: str
    peer_id: str
    display_name: str | None
    timestamp_ms: int
    text: str
    provenance: str
    verified: bool | None
    ingress: str | None
    hops_left: int | None


@dataclass(frozen=True, slots=True)
class FileEvent:
    """A signed public file received by a backend with file mode enabled."""

    key: str
    peer_id: str
    display_name: str | None
    timestamp_ms: int
    kind: str
    filename: str | None
    mime_type: str
    data: bytes
    provenance: str
    verified: bool
    ingress: str | None
    hops_left: int | None


@dataclass(frozen=True, slots=True)
class SendResult:
    """One send result correlated by ``request_id``.

    A send that entered the outbound lane carries its message ``key``
    through its terminal result.
    """

    request_id: str
    state: str
    key: str | None
    links: tuple[str, ...]
    links_per_frame: tuple[tuple[str, ...], ...]


@dataclass(frozen=True, slots=True)
class Goodbye:
    """Last backend line: local resource release and scoped OS observations."""

    reason: str
    radio_released: bool
    os_held_links: tuple[str, ...]
    os_held_links_known: bool | None = None


@dataclass(frozen=True, slots=True)
class ErrorEvent:
    """Refused input: ``reason`` and the ``request_id`` when one was given."""

    reason: str | None
    request_id: str | None


ParsedBackendFrame = (
    HelloInfo
    | RadioState
    | MessageEvent
    | FileEvent
    | SendResult
    | Goodbye
    | ErrorEvent
)


# ---------------------------------------------------------------------------
# Controller frames (stdin)
# ---------------------------------------------------------------------------


def encode_send_public(request_id: str, text: str) -> str:
    """Encode one ``send_public`` request line.

    Raises :class:`BitchatProtocolError` when the serialized line would
    exceed the backend's stdin bound: the backend refuses oversized lines
    with an ``error`` event, so refusing locally with the same honesty
    keeps the request off the wire.
    """
    line = _send_public_line(request_id, text)
    try:
        size = len(line.encode("utf-8")) + 1
    except UnicodeEncodeError as exc:
        raise BitchatProtocolError("send_public text is not valid UTF-8") from exc
    if size > MAX_STDIN_LINE_BYTES:
        raise BitchatProtocolError(
            "send_public line exceeds the backend stdin bound of "
            f"{MAX_STDIN_LINE_BYTES} bytes; refusing before submission"
        )
    return line


def encode_send_public_file(
    request_id: str, *, filename: str | None, mime_type: str, data: bytes
) -> str:
    """Encode one bounded, self-contained file command."""
    validate_file_metadata(filename, mime_type)
    if not data or len(data) > PUBLIC_FILE_BYTES:
        raise BitchatProtocolError("public file bytes are outside the supported range")
    line = _encode(
        {
            "v": PROTOCOL_VERSION,
            "type": "send_public_file",
            "request_id": request_id,
            "filename": filename,
            "mime_type": mime_type,
            "data_b64": base64.b64encode(data).decode("ascii"),
        }
    )
    if len(line.encode("utf-8")) + 1 > MAX_FILE_STDIN_LINE_BYTES:
        raise BitchatProtocolError("public file command exceeds the backend line limit")
    return line


_SEND_REQUEST_PREFIX = "medre-send-"
_SEND_REQUEST_ID_TEMPLATE = _SEND_REQUEST_PREFIX + "0" * 32


def new_send_request_id() -> str:
    """Allocate an ASCII request ID with a fixed wire length."""
    return _SEND_REQUEST_PREFIX + uuid4().hex


def _send_public_line(request_id: str, text: str) -> str:
    return _encode(
        {
            "v": PROTOCOL_VERSION,
            "type": "send_public",
            "request_id": request_id,
            "text": text,
        }
    )


def fit_send_text(text: str) -> str:
    """Keep the longest text prefix that fits after JSON escaping."""

    def fits(end: int) -> bool:
        return (
            len(
                _send_public_line(_SEND_REQUEST_ID_TEMPLATE, text[:end]).encode("utf-8")
            )
            + 1
            <= MAX_STDIN_LINE_BYTES
        )

    low, high = 0, len(text)
    if fits(high):
        return text
    while low + 1 < high:
        middle = (low + high) // 2
        if fits(middle):
            low = middle
        else:
            high = middle
    return text[:low]


def encode_radio_state_request() -> str:
    """Encode an on-demand ``radio_state`` request line."""
    return _encode({"v": PROTOCOL_VERSION, "type": "radio_state"})


def encode_shutdown() -> str:
    """Encode the ``shutdown`` command line."""
    return _encode({"v": PROTOCOL_VERSION, "type": "shutdown"})


# ---------------------------------------------------------------------------
# Parsing
# ---------------------------------------------------------------------------


def parse_line(line: str) -> ParsedBackendFrame:
    """Parse one backend stdout line into a typed frame.

    Raises :class:`BitchatProtocolError` for malformed JSON, a missing or
    wrong ``v``, an unknown ``type``, or a line that violates the bound.
    The subprocess never crashes on bad input; neither does the adapter.
    """
    if len(line.encode("utf-8", "replace")) > MAX_STDOUT_LINE_BYTES:
        raise BitchatProtocolError(
            f"backend line exceeds the {MAX_STDOUT_LINE_BYTES} byte bound"
        )
    try:
        raw = json.loads(line)
    except (ValueError, RecursionError) as exc:
        raise BitchatProtocolError("malformed JSON from backend") from exc
    if not isinstance(raw, dict):
        raise BitchatProtocolError("backend frame must be a JSON object")
    if type(raw.get("v")) is not int or raw["v"] != PROTOCOL_VERSION:
        raise BitchatProtocolError(
            "backend frame has missing or unsupported protocol version"
        )
    frame_type = raw.get("type")
    parsers: dict[str, Callable[[dict[str, Any]], ParsedBackendFrame]] = {
        "hello": _parse_hello,
        "radio_state": _parse_radio_state,
        "message": _parse_message,
        "file": _parse_file,
        "send_result": _parse_send_result,
        "goodbye": _parse_goodbye,
        "error": _parse_error,
    }
    parser = parsers.get(frame_type) if isinstance(frame_type, str) else None
    if parser is None:
        raise BitchatProtocolError("unknown backend frame type")
    return parser(raw)


def _encode(payload: dict[str, Any]) -> str:
    try:
        return json.dumps(payload, ensure_ascii=False)
    except (TypeError, ValueError) as exc:  # pragma: no cover - dict inputs only
        raise BitchatProtocolError(f"cannot serialize command: {exc}") from exc


def _parse_hello(raw: dict[str, Any]) -> HelloInfo:
    node = raw.get("node")
    if not isinstance(node, dict):
        raise BitchatProtocolError("hello frame must carry a node object")
    peer_id = node.get("peer_id")
    if not isinstance(peer_id, str) or not peer_id:
        raise BitchatProtocolError("hello node.peer_id must be a non-empty string")
    nickname = node.get("nickname")
    protocol = raw.get("protocol")
    if not isinstance(protocol, int) or isinstance(protocol, bool):
        raise BitchatProtocolError("hello protocol must be an integer")
    file_limit = raw.get("public_file_max_bytes")
    if file_limit is not None and (type(file_limit) is not int or file_limit < 1):
        raise BitchatProtocolError("hello public_file_max_bytes must be positive")
    return HelloInfo(
        protocol=protocol,
        app_version=_optional_str(raw.get("app_version")),
        peer_id=peer_id,
        nickname=_optional_str(nickname),
        identity_path=_optional_str(raw.get("identity")),
        advertise=_optional_bool(raw.get("advertise")),
        public_file_max_bytes=(
            min(file_limit, PUBLIC_FILE_BYTES) if file_limit else None
        ),
    )


def _parse_radio_state(raw: dict[str, Any]) -> RadioState:
    ready = raw.get("ready")
    if not isinstance(ready, bool):
        raise BitchatProtocolError("radio_state ready must be a boolean")
    stats_raw = raw.get("stats")
    stats: dict[str, int] = {}
    if isinstance(stats_raw, dict):
        for name, value in stats_raw.items():
            if isinstance(value, int) and not isinstance(value, bool):
                stats[str(name)] = value
    return RadioState(
        ready=ready,
        reason=_optional_str(raw.get("reason")),
        advertising=_optional_bool(raw.get("advertising")),
        advertising_error=_optional_str(raw.get("advertising_error")),
        links=_radio_count(raw, "links"),
        link_ids=_str_list(raw.get("link_ids")),
        neighbors=_radio_count(raw, "neighbors"),
        stats=stats,
    )


def _parse_message(raw: dict[str, Any]) -> MessageEvent:
    key = raw.get("key")
    if not isinstance(key, str) or not key:
        raise BitchatProtocolError("message key must be a non-empty string")
    peer_id = raw.get("peer_id")
    if not isinstance(peer_id, str) or not peer_id:
        raise BitchatProtocolError("message peer_id must be a non-empty string")
    text = raw.get("text")
    if not isinstance(text, str):
        raise BitchatProtocolError("message text must be a string")
    provenance = raw.get("provenance")
    if not isinstance(provenance, str) or provenance not in MESSAGE_PROVENANCE_VALUES:
        raise BitchatProtocolError("message provenance must be live or gossip")
    timestamp_ms = raw.get("timestamp_ms")
    if not isinstance(timestamp_ms, int) or isinstance(timestamp_ms, bool):
        raise BitchatProtocolError("message timestamp_ms must be an integer")
    verified = raw.get("verified")
    if verified is not None and not isinstance(verified, bool):
        raise BitchatProtocolError("message verified must be a boolean or null")
    if not message_key_matches(key, peer_id, timestamp_ms):
        raise BitchatProtocolError("message key disagrees with its sender or timestamp")
    try:
        text.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise BitchatProtocolError("message text is not valid UTF-8") from exc
    return MessageEvent(
        key=key,
        peer_id=peer_id,
        display_name=_optional_str(raw.get("display_name")),
        timestamp_ms=timestamp_ms,
        text=text,
        provenance=str(provenance),
        verified=verified,
        ingress=_optional_str(raw.get("ingress")),
        hops_left=(
            raw.get("hops_left")
            if isinstance(raw.get("hops_left"), int)
            and not isinstance(raw.get("hops_left"), bool)
            else None
        ),
    )


def _parse_send_result(raw: dict[str, Any]) -> SendResult:
    request_id = raw.get("request_id")
    if not isinstance(request_id, str) or not request_id:
        raise BitchatProtocolError("send_result request_id must be a non-empty string")
    state = raw.get("state")
    if not isinstance(state, str) or state not in SEND_RESULT_STATES:
        raise BitchatProtocolError(
            "send_result state is outside the supported vocabulary"
        )
    key = raw.get("key")
    if key is not None and not isinstance(key, str):
        raise BitchatProtocolError("send_result key must be a string or null")
    links = _str_list(raw.get("links"))
    if state == "sent_local" and (
        (parse_message_key(key) is None and parse_file_key(key) is None)
        or not any(links)
    ):
        raise BitchatProtocolError(
            "sent_local requires a native message key and at least one link"
        )
    links_per_frame_raw = raw.get("links_per_frame")
    links_per_frame: tuple[tuple[str, ...], ...] = ()
    if isinstance(links_per_frame_raw, list):
        links_per_frame = tuple(
            _str_list(frame_links) for frame_links in links_per_frame_raw
        )
    return SendResult(
        request_id=request_id,
        state=str(state),
        key=key,
        links=links,
        links_per_frame=links_per_frame,
    )


def validate_file_metadata(
    filename: object, mime_type: object
) -> tuple[str | None, str]:
    if filename is not None:
        if (
            not isinstance(filename, str)
            or not filename.strip()
            or filename in (".", "..")
            or any(c in filename for c in ("/", "\\"))
        ):
            raise BitchatProtocolError("file filename must be a safe basename")
        try:
            too_long = len(filename.encode("utf-8")) > 255
        except UnicodeEncodeError as exc:
            raise BitchatProtocolError("file filename is not valid UTF-8") from exc
        if too_long or any(ord(c) < 32 or 127 <= ord(c) < 160 for c in filename):
            raise BitchatProtocolError("file filename is invalid")
    if (
        not isinstance(mime_type, str)
        or len(mime_type) > 127
        or "/" not in mime_type
        or any(not 33 <= ord(c) <= 126 for c in mime_type)
    ):
        raise BitchatProtocolError("file MIME type is invalid")
    return filename, mime_type


def _parse_file(raw: dict[str, Any]) -> FileEvent:
    key = raw.get("key")
    parsed = parse_file_key(key)
    peer_id = raw.get("peer_id")
    timestamp_ms = raw.get("timestamp_ms")
    if (
        not isinstance(key, str)
        or parsed is None
        or parsed.sender != peer_id
        or type(timestamp_ms) is not int
        or parsed.timestamp_ms != timestamp_ms
        or raw.get("verified") is not True
    ):
        raise BitchatProtocolError(
            "file requires verified sender and timestamp evidence"
        )
    provenance = raw.get("provenance")
    if provenance not in MESSAGE_PROVENANCE_VALUES:
        raise BitchatProtocolError("file provenance must be live or gossip")
    kind = raw.get("kind")
    if kind not in ("image", "audio", "file"):
        raise BitchatProtocolError("file kind is unsupported")
    filename, mime_type = validate_file_metadata(
        raw.get("filename"), raw.get("mime_type")
    )
    encoded = raw.get("data_b64")
    if (
        not isinstance(encoded, str)
        or len(encoded) > ((PUBLIC_FILE_BYTES + 2) // 3) * 4
    ):
        raise BitchatProtocolError("file payload exceeds the encoded byte limit")
    try:
        data = base64.b64decode(encoded, validate=True)
    except (ValueError, binascii.Error) as exc:
        raise BitchatProtocolError("file data is not base64") from exc
    if not data or len(data) > PUBLIC_FILE_BYTES:
        raise BitchatProtocolError("file payload is outside the byte limit")
    hops = raw.get("hops_left")
    return FileEvent(
        key=key,
        peer_id=peer_id,
        display_name=_optional_str(raw.get("display_name")),
        timestamp_ms=timestamp_ms,
        kind=kind,
        filename=filename,
        mime_type=mime_type,
        data=data,
        provenance=provenance,
        verified=True,
        ingress=_optional_str(raw.get("ingress")),
        hops_left=hops if type(hops) is int else None,
    )


def _parse_goodbye(raw: dict[str, Any]) -> Goodbye:
    reason = raw.get("reason")
    if not isinstance(reason, str) or reason not in GOODBYE_REASONS:
        raise BitchatProtocolError("goodbye reason is outside the supported vocabulary")
    radio_released = raw.get("radio_released")
    if not isinstance(radio_released, bool):
        raise BitchatProtocolError("goodbye radio_released must be a boolean")
    known = raw.get("os_held_links_known")
    if known is not None and not isinstance(known, bool):
        raise BitchatProtocolError("goodbye os_held_links_known must be a boolean")
    return Goodbye(
        reason=str(reason),
        radio_released=radio_released,
        os_held_links=_str_list(raw.get("os_held_links")),
        os_held_links_known=known,
    )


def _parse_error(raw: dict[str, Any]) -> ErrorEvent:
    return ErrorEvent(
        reason=_optional_str(raw.get("reason")),
        request_id=_optional_str(raw.get("request_id")),
    )


def _radio_count(raw: dict[str, Any], field: str) -> int:
    value = raw.get(field, 0)
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        raise BitchatProtocolError(
            f"radio_state {field} must be a non-negative integer"
        )
    return value


def _optional_str(value: object) -> str | None:
    if isinstance(value, str):
        try:
            value.encode("utf-8")
        except UnicodeEncodeError as exc:
            raise BitchatProtocolError(
                "backend string field is not valid UTF-8"
            ) from exc
        return value
    return None


def _optional_bool(value: object, *, allow_none: bool = False) -> bool | None:
    if isinstance(value, bool):
        return value
    if allow_none and value is None:
        return None
    return None


def _str_list(value: object) -> tuple[str, ...]:
    if not isinstance(value, list):
        return ()
    return tuple(item for item in value if isinstance(item, str))
