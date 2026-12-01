"""Fake bitchat adapter for testing and core's fake adapter kind.

:class:`FakeBitchatAdapter` simulates a bitchat transport adapter without
any backend process, Bluetooth, or hardware. It mirrors the real
:class:`~medre.adapters.bitchat.adapter.BitchatAdapter` shape for core's
``adapter_kind: fake`` selection, the smoke path, and unit tests, using
the same classifier and codec as the real adapter.

This in-memory fake is *not* the subprocess fake: the deterministic fake
backend process that exercises the real adapter end to end lives in
:mod:`medre.adapters.bitchat.fake_backend`.
"""

from __future__ import annotations

import logging
import uuid
from dataclasses import replace
from datetime import datetime, timezone
from typing import Any

from medre.core.contracts.adapter import (
    AdapterCapabilities,
    AdapterContext,
    AdapterContract,
    AdapterHandoffResult,
    AdapterInfo,
    AdapterPermanentError,
    AdapterRole,
    AdapterSendError,
)
from medre.core.events.canonical import CanonicalEvent
from medre.core.events.kinds import EventKind
from medre.core.events.metadata import EventMetadata
from medre.core.rendering.renderer import RenderingResult

from medre.adapters.bitchat.codec import BitchatCodec
from medre.adapters.bitchat.event_shape import BITCHAT_NATIVE_SCHEMA_VERSION
from medre.adapters.bitchat.limits import DEFAULT_CHANNEL, PUBLIC_TEXT_BYTES
from medre.adapters.bitchat.packet_classifier import BitchatMessageGate
from medre.adapters.bitchat.protocol import MessageEvent
from medre.config.adapters.bitchat import BitchatConfig

_logger = logging.getLogger(__name__)

_MAX_FAKE_HISTORY: int = 1000

_FAKE_BITCHAT_CAPABILITIES = AdapterCapabilities(
    text=True,
    title=False,
    replies="unsupported",
    threads="unsupported",
    reactions="unsupported",
    edits="unsupported",
    deletes="unsupported",
    attachments=False,
    metadata_fields=False,
    store_and_forward=False,
    direct_messages=False,
    channels=True,
    mesh_routing=True,
    max_text_bytes=PUBLIC_TEXT_BYTES,
    max_text_chars=None,
)


class FakeBitchatAdapter(AdapterContract):
    """Simulated bitchat transport adapter for testing.

    Stores every outbound payload delivered via :meth:`deliver` and every
    inbound event published via :meth:`simulate_inbound` in public lists
    that test code can inspect.

    Parameters
    ----------
    config:
        A :class:`BitchatConfig` instance. Defaults to a fake config for
        the given *adapter_id*.
    """

    adapter_id: str
    platform: str = "bitchat"
    role: AdapterRole = AdapterRole.TRANSPORT

    def __init__(
        self,
        config: BitchatConfig | None = None,
        *,
        adapter_id: str | None = None,
    ) -> None:
        super().__init__()
        if config is None:
            if adapter_id is None:
                adapter_id = "fake_bitchat"
            config = BitchatConfig(adapter_id=adapter_id)
        self._config = config.validate()
        self._capabilities = replace(_FAKE_BITCHAT_CAPABILITIES)
        self.adapter_id = config.adapter_id
        self.ctx: AdapterContext | None = None
        self.delivered_payloads: list[RenderingResult] = []
        self.inbound_events: list[CanonicalEvent] = []
        self._started: bool = False
        self._codec = BitchatCodec(config.adapter_id, config.channel)
        self._gate = BitchatMessageGate(own_peer_id="aa" * 8)
        self._deliver_failure: bool = False
        self._health_lifecycle_epoch: int = 0

    def set_deliver_failure(self, fail: bool = True) -> None:
        """Configure the adapter to raise on the next ``deliver()`` call."""
        self._deliver_failure = fail

    # -- Lifecycle ----------------------------------------------------------

    async def start(self, ctx: AdapterContext) -> None:
        """Store the context and mark the adapter as started."""
        if self._started:
            return
        self.ctx = ctx
        self._mark_started(ctx)
        self._started = True
        self._health_lifecycle_epoch += 1
        ctx.logger.info("FakeBitchatAdapter %s started", self.adapter_id)

    async def stop(self, timeout: float = 5.0) -> None:
        """Mark the adapter as stopped."""
        if not self._started:
            return
        self._started = False
        self._health_lifecycle_epoch += 1
        if self.ctx is not None:
            self.ctx.logger.info("FakeBitchatAdapter %s stopped", self.adapter_id)

    async def health_check(self) -> AdapterInfo:
        """Return a healthy :class:`AdapterInfo` snapshot."""
        return AdapterInfo(
            adapter_id=self.adapter_id,
            platform=self.platform,
            role=self.role,
            version="0.3.0",
            capabilities=self._capabilities,
            health="healthy" if self._started else "unknown",
        )

    def diagnostics(self) -> dict[str, Any]:
        """Return a diagnostics snapshot mirroring the real adapter shape."""
        return {
            "adapter_id": self.adapter_id,
            "platform": self.platform,
            "started": self._started,
            "mode": "fake",
            "health": "healthy" if self._started else None,
            "health_lifecycle_epoch": self._health_lifecycle_epoch,
            "channel": self._config.channel,
            "delivered_count": len(self.delivered_payloads),
            "inbound_count": len(self.inbound_events),
        }

    # -- Outbound delivery --------------------------------------------------

    async def deliver(self, result: RenderingResult) -> AdapterHandoffResult:
        """Accept an outbound rendered payload for delivery.

        Raises
        ------
        AdapterPermanentError
            If *result* is not a :class:`RenderingResult`.
        AdapterSendError
            If ``set_deliver_failure(True)`` was called.
        """
        if not isinstance(result, RenderingResult):
            raise AdapterPermanentError(
                f"FakeBitchatAdapter.deliver() accepts RenderingResult only, "
                f"got {type(result).__name__}. Use simulate_inbound() for "
                f"the inbound path."
            )
        if result.radio_plan is not None:
            raise AdapterPermanentError("bitchat does not implement radio plans")
        if not isinstance(result.payload, dict) or not isinstance(
            result.payload.get("text"), str
        ):
            raise AdapterPermanentError("bitchat rendered text must be a string")
        channel = result.payload.get("channel")
        if channel is None:
            channel = self._config.channel
        if (
            result.target_adapter != self.adapter_id
            or result.target_channel not in (None, self._config.channel)
            or channel != self._config.channel
        ):
            raise AdapterPermanentError(
                "fake Bitchat target differs from the configured mesh"
            )
        if self._deliver_failure:
            self._deliver_failure = False
            raise AdapterSendError(
                "FakeBitchatAdapter: simulated send failure", transient=True
            )

        if result.before_native_send is not None:
            await result.before_native_send()

        self.delivered_payloads.append(result)
        if len(self.delivered_payloads) > _MAX_FAKE_HISTORY:
            del self.delivered_payloads[
                : len(self.delivered_payloads) - _MAX_FAKE_HISTORY
            ]

        return AdapterHandoffResult(
            native_channel_id=self._config.channel,
            confirmation_level="local_transport",
            note="fake adapter — simulated completed local BLE handoff",
            metadata={
                "bitchat": {
                    "schema_version": BITCHAT_NATIVE_SCHEMA_VERSION,
                    "send_state": "sent_local",
                }
            },
        )

    # -- Inbound simulation -------------------------------------------------

    async def simulate_inbound(self, event: MessageEvent) -> None:
        """Simulate one backend ``message`` frame through the real gates.

        Classification (own echo, gossip, empty text) and decode use the
        same classifier and codec as the real adapter.
        """
        if self.ctx is None:
            raise RuntimeError(
                f"Adapter {self.adapter_id!r} has not been started; "
                "call start() before simulate_inbound()."
            )
        if not self._started:
            return
        classification = self._gate.classify(event)
        if classification.action != "relay":
            return
        canonical = self._codec.decode(event, own_peer_id=self._gate.own_peer_id)
        await self.publish_inbound(canonical)
        self.inbound_events.append(canonical)
        if len(self.inbound_events) > _MAX_FAKE_HISTORY:
            del self.inbound_events[: len(self.inbound_events) - _MAX_FAKE_HISTORY]

    # -- Test helpers -------------------------------------------------------

    def make_event(
        self,
        text: str = "hello",
        event_kind: str = EventKind.MESSAGE_TEXT,
        channel: str | None = None,
        **extra_payload: object,
    ) -> CanonicalEvent:
        """Create a minimal :class:`CanonicalEvent` for testing.

        Implements MEDRE's optional smoke-source event factory contract
        so the core smoke runtime can inject via this fake adapter.
        """
        ch = channel if channel is not None else self._config.channel
        return CanonicalEvent(
            event_id=str(uuid.uuid4()),
            event_kind=event_kind,
            schema_version=1,
            timestamp=datetime.now(timezone.utc),
            source_adapter=self.adapter_id,
            source_transport_id=self._gate.own_peer_id or self.adapter_id,
            source_channel_id=ch,
            parent_event_id=None,
            lineage=(),
            relations=(),
            payload={"body": text, **extra_payload},
            metadata=EventMetadata(),
        )

    def make_message_event(
        self,
        text: str = "hello mesh",
        peer_id: str = "bb" * 8,
        timestamp_ms: int = 1700000000000,
        provenance: str = "live",
        verified: bool | None = True,
        display_name: str | None = "remote-peer",
    ) -> MessageEvent:
        """Build one deterministic backend ``message`` frame for tests."""
        import hashlib

        digest = hashlib.sha256(text.encode("utf-8")).hexdigest()
        key = f"bitchat.pub.v1:{peer_id}:{timestamp_ms}:{digest}"
        return MessageEvent(
            key=key,
            peer_id=peer_id,
            display_name=display_name,
            timestamp_ms=timestamp_ms,
            text=text,
            provenance=provenance,
            verified=verified,
            ingress="in:AA",
            hops_left=7,
        )

    @property
    def is_started(self) -> bool:
        """Whether :meth:`start` has been called without a stop."""
        return self._started


__all__ = ["FakeBitchatAdapter", "DEFAULT_CHANNEL"]
