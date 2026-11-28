"""Versioned bitchat native-metadata contract."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from medre.adapters.metadata import current_namespace as _current_namespace
from medre.adapters.metadata import versioned_namespace as _versioned_namespace

BITCHAT_NATIVE_NAMESPACE = "bitchat"
BITCHAT_NATIVE_SCHEMA_VERSION = 1


@dataclass(frozen=True, slots=True)
class _BitchatNativeEvent:
    schema_version: int
    key: str
    peer_id: str
    display_name: str | None
    timestamp_ms: int
    provenance: str
    verified: bool | None
    ingress: str | None
    hops_left: int | None
    channel: str
    gate: dict[str, object]

    def to_dict(self) -> dict[str, object]:
        data: dict[str, object] = {
            "schema_version": self.schema_version,
            "key": self.key,
            "peer_id": self.peer_id,
            "display_name": self.display_name,
            "timestamp_ms": self.timestamp_ms,
            "provenance": self.provenance,
            "verified": self.verified,
            "ingress": self.ingress,
            "hops_left": self.hops_left,
            "channel": self.channel,
            "gate": dict(self.gate),
        }
        return data


def build_bitchat_native_metadata(
    *,
    key: str,
    peer_id: str,
    display_name: str | None,
    timestamp_ms: int,
    provenance: str,
    verified: bool | None,
    ingress: str | None,
    hops_left: int | None,
    channel: str,
    gate: dict[str, object],
) -> dict[str, object]:
    """Build the sole supported bitchat CanonicalEvent native shape."""
    event = _BitchatNativeEvent(
        schema_version=BITCHAT_NATIVE_SCHEMA_VERSION,
        key=key,
        peer_id=peer_id,
        display_name=display_name,
        timestamp_ms=timestamp_ms,
        provenance=provenance,
        verified=verified,
        ingress=ingress,
        hops_left=hops_left,
        channel=channel,
        gate=gate,
    )
    return {BITCHAT_NATIVE_NAMESPACE: event.to_dict()}


def bitchat_versioned_namespace(
    native_data: Mapping[str, Any],
) -> Mapping[str, Any]:
    """Return any positively versioned bitchat namespace for detection."""
    return _versioned_namespace(native_data, BITCHAT_NATIVE_NAMESPACE)


def bitchat_namespace(native_data: Mapping[str, Any]) -> Mapping[str, Any]:
    """Return the current bitchat namespace or an empty mapping."""
    return _current_namespace(
        native_data,
        BITCHAT_NATIVE_NAMESPACE,
        BITCHAT_NATIVE_SCHEMA_VERSION,
    )
