"""Project versioned bitchat native metadata into generic attribution.

The codec persists the backend's stable key, sender peer id, display
name, timestamp, provenance, and verification state under
``native.bitchat``. Platform detection accepts a positively versioned
bitchat namespace; field projection reads only the current schema
version.

Authorship presentation follows the backend's evidence: ``verified`` is
``True`` when the specific message verified against the sender's signed
announce, ``False`` when the check ran and failed, and ``None`` when the
router had no verified peer key. ``None`` projects ``unknown`` — never a
trust claim the backend did not make.
"""

from __future__ import annotations

from typing import Any

from medre.adapters.bitchat.event_shape import (
    bitchat_namespace,
    bitchat_versioned_namespace,
)

__all__ = [
    "ProjectionMap",
    "is_bitchat_native",
    "project_bitchat_attribution",
]

# Type alias for the generic field map returned by the projection helper.
ProjectionMap = dict[str, str | None]


def is_bitchat_native(native_data: dict[str, Any]) -> bool:
    """Return whether *native_data* carries a versioned bitchat namespace."""
    return bool(bitchat_versioned_namespace(native_data))


def project_bitchat_attribution(
    native_data: dict[str, Any],
    *,
    source_transport_id: str | None = None,
) -> ProjectionMap:
    """Project the current bitchat native namespace into generic fields."""
    del source_transport_id
    bitchat = bitchat_namespace(native_data)
    peer_id = _str(bitchat.get("peer_id"))
    display_name = _label_str(bitchat.get("display_name"))
    key = _str(bitchat.get("key"))
    verified = bitchat.get("verified")
    if verified is True:
        verification = "verified"
    elif verified is False:
        verification = "unverified"
    else:
        verification = "unknown"
    sender_label = display_name
    return {
        "source_sender_id": peer_id,
        "source_native_channel_id": _str(bitchat.get("channel")),
        "source_native_message_id": key,
        "source_sender_label": sender_label,
        "source_sender_short_label": sender_label,
        "source_sender_handle": None,
        "source_sender_label_raw": display_name,
        "source_sender_short_label_raw": display_name,
        "source_sender_verification": verification,
    }


def _str(value: object) -> str | None:
    """Coerce *value* to ``str`` or return ``None`` for missing/empty."""
    if value is None:
        return None
    s = str(value)
    return s if s else None


def _label_str(value: object) -> str | None:
    """Strict label coercion: genuine strings only, trimmed, never ``str()``."""
    if not isinstance(value, str):
        return None
    trimmed = value.strip()
    return trimmed or None
