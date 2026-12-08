"""The backend's stable public-message key is the adapter's native identity.

The Witchat headless contract defines the stable key
``bitchat.pub.v1:<sender_hex>:<timestamp_ms>:<sha256-of-body>`` (see
``docs/HEADLESS.md`` at the revision recorded in ``docs/BACKEND.md``). It
survives relay hops, reconnects and fragment reassembly, and distinguishes
two valid same-sender, same-timestamp messages through the body digest.
The backend owns the derivation — a MEDRE-side re-derivation would fork
the wire contract — so this module validates and parses the key without
ever rebuilding one: a received message's key is used verbatim as the
canonical event's native ref and the adapter dedup identity, exactly the
native-ID-for-dedup boundary the design handoff requires.
"""

from __future__ import annotations

import re
from typing import Final

__all__ = [
    "BITCHAT_KEY_PREFIX",
    "KeyComponents",
    "parse_message_key",
]

BITCHAT_KEY_PREFIX: Final[str] = "bitchat.pub.v1:"
"""Prefix marking a Witchat headless public-message stable key."""

_KEY_RE = re.compile(
    r"^bitchat\.pub\.v1:(?P<sender>[0-9a-f]+):(?P<ts>[0-9]+):(?P<digest>[0-9a-f]{64})$"
)
_FILE_KEY_RE = re.compile(
    r"^bitchat\.file\.v1:(?P<sender>[0-9a-f]+):(?P<ts>[0-9]+):(?P<digest>[0-9a-f]{64})$"
)


class KeyComponents:
    """Parsed parts of one stable public-message key.

    Attributes
    ----------
    sender:
        Sender id hex as carried on the key.
    timestamp_ms:
        Packet timestamp in milliseconds as carried on the key.
    body_digest:
        SHA-256 hex digest of the UTF-8 body.
    """

    __slots__ = ("sender", "timestamp_ms", "body_digest")

    def __init__(self, sender: str, timestamp_ms: int, body_digest: str) -> None:
        self.sender = sender
        self.timestamp_ms = timestamp_ms
        self.body_digest = body_digest

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, KeyComponents):
            return NotImplemented
        return (
            self.sender == other.sender
            and self.timestamp_ms == other.timestamp_ms
            and self.body_digest == other.body_digest
        )

    def __repr__(self) -> str:  # pragma: no cover - debug aid
        return (
            f"KeyComponents(sender={self.sender!r}, "
            f"timestamp_ms={self.timestamp_ms!r}, "
            f"body_digest={self.body_digest!r})"
        )


def parse_message_key(key: object) -> KeyComponents | None:
    """Parse a stable public-message key, or return ``None``.

    The backend supplies the key on every ``message`` event and on every
    admitted send's terminal ``send_result``. A malformed or foreign key
    never raises into ingress: the caller decides how to account a frame
    without a usable native identity.
    """
    return _parse_key(key, _KEY_RE)


def parse_file_key(key: object) -> KeyComponents | None:
    """Parse a signed public file's stable native key."""
    return _parse_key(key, _FILE_KEY_RE)


def _parse_key(key: object, pattern: re.Pattern[str]) -> KeyComponents | None:
    if not isinstance(key, str):
        return None
    match = pattern.fullmatch(key)
    if match is None:
        return None
    timestamp = match.group("ts")
    if len(timestamp) > 20:
        return None
    try:
        timestamp_ms = int(timestamp)
    except ValueError:
        return None
    if timestamp_ms > 2**64 - 1:
        return None
    return KeyComponents(
        sender=match.group("sender"),
        timestamp_ms=timestamp_ms,
        body_digest=match.group("digest"),
    )


def message_key_matches(key: object, peer_id: str, timestamp_ms: int) -> bool:
    """Check the identity fields duplicated by a backend message frame."""
    parsed = parse_message_key(key)
    return (
        parsed is not None
        and parsed.sender == peer_id
        and parsed.timestamp_ms == timestamp_ms
    )


def file_key_matches(key: object, peer_id: str, timestamp_ms: int) -> bool:
    """Check the identity fields duplicated by a verified public file frame."""
    parsed = parse_file_key(key)
    return (
        parsed is not None
        and parsed.sender == peer_id
        and parsed.timestamp_ms == timestamp_ms
    )
