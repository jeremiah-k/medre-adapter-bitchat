"""Codec decoding of backend messages into canonical events."""

from __future__ import annotations

import pytest
from medre.core.events.kinds import EventKind

from medre.adapters.bitchat.codec import BitchatCodec
from medre.adapters.bitchat.errors import BitchatCodecError
from medre.adapters.bitchat.event_shape import (
    BITCHAT_NATIVE_SCHEMA_VERSION,
    bitchat_namespace,
)
from medre.adapters.bitchat.protocol import MessageEvent


def make_message(
    text: str = "hello mesh",
    peer_id: str = "bb" * 8,
    timestamp_ms: int = 1700000000000,
    provenance: str = "live",
    verified: bool | None = True,
    display_name: str | None = "remote-peer",
) -> MessageEvent:
    import hashlib

    digest = hashlib.sha256(text.encode("utf-8")).hexdigest()
    return MessageEvent(
        key=f"bitchat.pub.v1:{peer_id}:{timestamp_ms}:{digest}",
        peer_id=peer_id,
        display_name=display_name,
        timestamp_ms=timestamp_ms,
        text=text,
        provenance=provenance,
        verified=verified,
        ingress="in:AA",
        hops_left=7,
    )


def test_decode_maps_stable_key_to_native_ref() -> None:
    codec = BitchatCodec("bitchat-1", "#mesh")
    event = codec.decode(make_message(text="hello mesh"))
    assert event.event_kind == EventKind.MESSAGE_CREATED
    assert event.source_adapter == "bitchat-1"
    assert event.source_transport_id == "bb" * 8
    assert event.source_channel_id == "#mesh"
    assert event.payload == {"body": "hello mesh"}
    assert event.source_native_ref is not None
    assert event.source_native_ref.adapter == "bitchat-1"
    assert event.source_native_ref.native_channel_id == "#mesh"
    assert event.source_native_ref.native_message_id == make_message().key


def test_decode_carries_versioned_native_metadata() -> None:
    codec = BitchatCodec("bitchat-1", "#mesh")
    event = codec.decode(make_message())
    namespace = bitchat_namespace(event.metadata.native.data)
    assert namespace["schema_version"] == BITCHAT_NATIVE_SCHEMA_VERSION
    assert namespace["peer_id"] == "bb" * 8
    assert namespace["provenance"] == "live"
    assert namespace["verified"] is True
    assert namespace["channel"] == "#mesh"
    assert namespace["ingress"] == "in:AA"


def test_decode_null_verified_is_preserved() -> None:
    codec = BitchatCodec("bitchat-1", "#mesh")
    event = codec.decode(make_message(verified=None))
    namespace = bitchat_namespace(event.metadata.native.data)
    assert namespace["verified"] is None


def test_decode_refuses_own_echo() -> None:
    codec = BitchatCodec("bitchat-1", "#mesh")
    with pytest.raises(BitchatCodecError):
        codec.decode(make_message(peer_id="aa" * 8), own_peer_id="aa" * 8)


def test_decode_refuses_foreign_key_shape() -> None:
    codec = BitchatCodec("bitchat-1", "#mesh")
    message = make_message()
    bad = MessageEvent(
        key="totally-not-a-key",
        peer_id=message.peer_id,
        display_name=None,
        timestamp_ms=message.timestamp_ms,
        text=message.text,
        provenance="live",
        verified=None,
        ingress=None,
        hops_left=None,
    )
    with pytest.raises(BitchatCodecError):
        codec.decode(bad)


def test_decode_refuses_non_message_input() -> None:
    codec = BitchatCodec("bitchat-1", "#mesh")
    with pytest.raises(BitchatCodecError):
        codec.decode({"type": "message"})  # type: ignore[arg-type]
