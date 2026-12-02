"""bitchat adapter codec for converting backend messages to canonical events.

:class:`BitchatCodec` converts a parsed backend
:class:`~medre.adapters.bitchat.protocol.MessageEvent` into a
:class:`~medre.core.events.canonical.CanonicalEvent`.

The backend's stable key (``bitchat.pub.v1:<sender>:<ts>:<sha256(body)>``)
is used verbatim as the durable native ref — the adapter never re-derives
or truncates it (see :mod:`~medre.adapters.bitchat.identity`). The codec
does not import any native library and holds no process state.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Callable

from medre.core.contracts.adapter import AdapterCodec
from medre.core.events.attachments import ATTACHMENT_PAYLOAD_KEY, AttachmentDescriptor
from medre.core.events.canonical import CanonicalEvent, NativeRef
from medre.core.events.kinds import EventKind
from medre.core.events.metadata import EventMetadata, NativeMetadata

from medre.adapters.bitchat.errors import BitchatCodecError
from medre.adapters.bitchat.event_shape import build_bitchat_native_metadata
from medre.adapters.bitchat.identity import file_key_matches, message_key_matches
from medre.adapters.bitchat.protocol import PROVENANCE_LIVE, FileEvent, MessageEvent


class BitchatCodec(AdapterCodec):
    """Decode helper for the bitchat adapter.

    Parameters
    ----------
    adapter_id:
        Identifier of the owning adapter (used for ``source_adapter`` and
        the native ref's adapter component).
    channel:
        The public mesh room this adapter serves; carried on every event
        as ``source_channel_id``.
    clock:
        Deterministic clock override for tests.
    """

    def __init__(
        self,
        adapter_id: str,
        channel: str,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._adapter_id = adapter_id
        self._channel = channel
        self._clock = clock or (lambda: datetime.now(timezone.utc))

    def decode(
        self,
        native_event: MessageEvent | FileEvent,
        *,
        own_peer_id: str | None = None,
        file_retention_enabled: bool = True,
    ) -> CanonicalEvent:
        """Convert one backend message event into a canonical event.

        Parameters
        ----------
        native_event:
            Parsed backend ``message`` frame. Classification (echo,
            gossip, empty-text gates) happened before decode; the codec
            accepts only relay-classified events.
        own_peer_id:
            The node identity reported on ``hello``. When it matches the
            message sender the decode is refused — an echo must never be
            encoded even if a caller bypassed the gate.
        file_retention_enabled:
            Whether a file descriptor accompanies bytes at admission. When
            retention is disabled the descriptor records policy refusal.

        Returns
        -------
        CanonicalEvent
            The framework-standard event with the stable key as its
            native ref.

        Raises
        ------
        BitchatCodecError
            If the event is not a backend message frame, is the node's
            own echo, or carries a key that violates the stable-key
            shape.
        """
        if not isinstance(native_event, (MessageEvent, FileEvent)):
            raise BitchatCodecError(
                f"bitchat codec accepts public message or file events, got "
                f"{type(native_event).__name__}"
            )
        if native_event.provenance != PROVENANCE_LIVE:
            raise BitchatCodecError("bitchat codec accepts only live public events")
        if own_peer_id is not None and native_event.peer_id == own_peer_id:
            raise BitchatCodecError("the node's own echo is never encoded")
        if isinstance(native_event, FileEvent):
            if not native_event.verified or not native_event.data:
                raise BitchatCodecError(
                    "bitchat file requires verified, nonempty content"
                )
            key_matches = file_key_matches
            kind = EventKind.MESSAGE_FILE
            descriptor = AttachmentDescriptor(
                kind=native_event.kind,
                filename=native_event.filename,
                mime_type=native_event.mime_type,
                size_bytes=len(native_event.data),
            )
            payload: dict[str, object] = {
                "body": "",
                ATTACHMENT_PAYLOAD_KEY: (
                    descriptor.to_declared_payload()
                    if file_retention_enabled
                    else descriptor.with_unavailable("policy_disabled").to_payload()
                ),
            }
        else:
            if not native_event.text:
                raise BitchatCodecError("bitchat codec accepts only nonempty text")
            key_matches = message_key_matches
            kind = EventKind.MESSAGE_CREATED
            payload = {"body": native_event.text}
        if not key_matches(
            native_event.key, native_event.peer_id, native_event.timestamp_ms
        ):
            raise BitchatCodecError(
                "backend key disagrees with its sender or timestamp"
            )

        source_native_ref = NativeRef(
            adapter=self._adapter_id,
            native_channel_id=self._channel,
            native_message_id=native_event.key,
        )
        native_meta = NativeMetadata(
            data=build_bitchat_native_metadata(
                key=native_event.key,
                peer_id=native_event.peer_id,
                display_name=native_event.display_name,
                timestamp_ms=native_event.timestamp_ms,
                provenance=native_event.provenance,
                verified=native_event.verified,
                ingress=native_event.ingress,
                hops_left=native_event.hops_left,
                channel=self._channel,
                gate={"action": "relay", "reason": "relay"},
            )
        )

        return CanonicalEvent(
            event_id=str(uuid.uuid4()),
            event_kind=kind,
            schema_version=1,
            timestamp=self._clock(),
            source_adapter=self._adapter_id,
            source_transport_id=native_event.peer_id,
            source_channel_id=self._channel,
            parent_event_id=None,
            lineage=(),
            relations=(),
            payload=payload,
            metadata=EventMetadata(native=native_meta),
            source_native_ref=source_native_ref,
        )
