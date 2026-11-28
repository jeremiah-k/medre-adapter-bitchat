"""bitchat transport adapter for the MEDRE framework.

:class:`BitchatAdapter` owns one Witchat headless backend subprocess and
bridges public mesh text between the backend and the MEDRE canonical
event stream.

Contract mapping (backend fact → adapter behavior)
--------------------------------------------------

=======================================  =======================================
``hello``                                node identity recorded; the adapter's
                                         echo suppression binds to the reported
                                         peer id
``radio_state`` ``ready=true``           adapter reports ``healthy``
``radio_state`` ``ready=false``          adapter reports ``degraded`` with the
                                         backend's ``reason`` in diagnostics — a
                                         working idle radio and a controller or
                                         registration failure differ honestly
``message`` ``provenance="live"``        classified ``relay``; decoded and
                                         published inbound with the backend's
                                         stable key as the native ref
``message`` ``provenance="gossip"``      **not forwarded by default** — counted
                                         and ignored; a config flag may enable
                                         gossip forwarding later, none is built
``message`` sender == own peer id        own echo; suppressed before any
                                         publish, so a send can never create an
                                         inbound event a route would relay back
``send_result`` ``sent_local``           ``AdapterHandoffResult`` with
                                         ``disposition="transport_handoff"``,
                                         ``confirmation_level="local_transport"``
                                         — completed local BLE handoff
``send_result`` ``no_link``/``no_radio``/``AdapterSendError`` (transient) —
``overflow``/``partial``/``uncertain``   honest failure
``send_result`` ``too_large``/``invalid`` ``AdapterPermanentError`` — the
                                         payload can never be admitted
``send_result`` ``queued`` only          intermediate; the deliver wait
                                         continues
deliver wait budget expires ``queued``-  deferred contract with attempt
only                                     provenance: ``disposition="deferred"``,
                                         ``confirmation_level="local_queue"``;
                                         the terminal result is reported later
                                         through ``report_delivery_feedback``
                                         (``sent_local`` → completed;
                                         refusals → ``permanent_failed``;
                                         transport failures → ``exhausted``).
                                         Without attempt provenance or a
                                         feedback sink the adapter never
                                         accepts deferred work — the budget
                                         expiry raises a transient send error
                                         instead
=======================================  =======================================

Dedup is native-ID based: the adapter suppresses repeated deliveries of
the same stable key in a bounded LRU so a native repeat cannot create a
second inbound event — and therefore never a second outbound route.
Relay policy beyond that belongs to core.
"""

from __future__ import annotations

import asyncio
import logging
import time as _time
from collections import OrderedDict
from typing import Any

from medre.core.contracts.adapter import (
    AdapterCapabilities,
    AdapterContext,
    AdapterContract,
    AdapterInfo,
    AdapterPermanentError,
    AdapterRole,
    AdapterSendError,
)
from medre.core.contracts.delivery import (
    AdapterHandoffResult,
    DeferredHandoffCompleted,
    DeferredHandoffFailed,
)
from medre.core.events.canonical import CanonicalEvent
from medre.core.rendering.renderer import RenderingResult

try:  # Optional core seam — absent on older medre cores.
    from medre.core.contracts.adapter import ProducerPressureReport
except ImportError:  # pragma: no cover - exercised only against older cores
    ProducerPressureReport = None  # type: ignore[assignment,misc]

try:  # Optional core type — absent on older medre cores.
    from medre.core.events.delivery import DeliveryAttemptProvenance
except ImportError:  # pragma: no cover - exercised only against older cores
    DeliveryAttemptProvenance = None  # type: ignore[assignment,misc]

from medre.adapters.bitchat.codec import BitchatCodec
from medre.adapters.bitchat.errors import BitchatConnectionError, BitchatSendError
from medre.adapters.bitchat.event_shape import BITCHAT_NATIVE_SCHEMA_VERSION
from medre.adapters.bitchat.limits import PUBLIC_TEXT_BYTES
from medre.adapters.bitchat.packet_classifier import (
    REASON_EMPTY_TEXT,
    REASON_GOSSIP,
    REASON_MALFORMED,
    REASON_OWN_ECHO,
    BitchatMessageGate,
)
from medre.adapters.bitchat.protocol import (
    HelloInfo,
    MessageEvent,
    RadioState,
    SendResult,
)
from medre.adapters.bitchat.transport import BitchatSubprocessTransport
from medre.config.adapters.bitchat import BitchatConfig

_ADAPTER_VERSION = "0.1.0"

_logger = logging.getLogger(__name__)

# Capabilities: one public broadcast channel, text only. Public broadcast
# carries no recipient acknowledgement, so nothing beyond a completed
# local BLE handoff is ever claimed.
_BITCHAT_CAPABILITIES = AdapterCapabilities(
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

# Maximum entries in the inbound dedup OrderedDict (LRU eviction). The
# backend keeps 4096 recent keys; the adapter LRU is a smaller honest
# front line and storage remains the durable dedup authority.
_DEDUP_MAX_SIZE = 1024

# Minimum seconds between capacity-full warnings, mirroring the family's
# rate limit that protects the owner loop.
_OVERFLOW_WARNING_INTERVAL = 5.0


class BitchatAdapter(AdapterContract):
    """Transport adapter for one Witchat headless public-mesh backend.

    Parameters
    ----------
    config:
        Validated :class:`~medre.config.adapters.bitchat.BitchatConfig`.
    """

    adapter_id: str
    platform: str = "bitchat"
    supports_radio_multipart: bool = False
    role: AdapterRole = AdapterRole.TRANSPORT

    def __init__(self, config: BitchatConfig) -> None:
        super().__init__()
        config.validate()
        self._config = config
        self.adapter_id = config.adapter_id
        self.ctx: AdapterContext | None = None
        self._codec = BitchatCodec(config.adapter_id, config.channel)
        self._gate = BitchatMessageGate()
        self._started: bool = False
        self._starting: bool = False
        self._background_tasks: set[asyncio.Task[Any]] = set()
        self._transport: BitchatSubprocessTransport | None = None

        # Inbound counters (reset on restart).
        self._messages_seen: int = 0
        self._messages_relayed: int = 0
        self._messages_gossip_ignored: int = 0
        self._own_echoes_suppressed: int = 0
        self._empty_text_ignored: int = 0
        self._malformed_key_ignored: int = 0
        self._inbound_published: int = 0
        self._dedup_suppressed: int = 0

        # Bounded callback admission (family pattern): the reader callback
        # reserves one slot per distinct message before scheduling the
        # publication task; refusals are reported as producer pressure and
        # leave the identity retryable.
        self._pending_callback_admissions: int = 0
        self._producer_scheduled_count: int = 0
        self._producer_overflow_count: int = 0
        self._producer_cancelled_before_admission_count: int = 0
        self._last_overflow_warning_at: float = float("-inf")
        self._callback_admission_epoch: int = 0

        # Inbound dedup keyed by the backend's stable key; bounded
        # OrderedDict with ownership tokens so a cancelled publication
        # releases only its own provisional reservation.
        self._inbound_dedup: OrderedDict[str, object] = OrderedDict()

        # Outbound accounting.
        self._sends_submitted: int = 0
        self._sends_completed_local: int = 0
        self._sends_deferred: int = 0
        self._sends_failed: int = 0
        self._send_failure_states: dict[str, int] = {}
        self._deferred_by_request: dict[str, Any] = {}
        self._deferred_finalized: int = 0

        # Health snapshot.
        self._last_health: str | None = None
        self._health_lifecycle_epoch: int = 0

    # -- Capabilities and health --------------------------------------------

    @property
    def _capabilities(self) -> AdapterCapabilities:
        """Report the honest public-broadcast capability set."""
        return _BITCHAT_CAPABILITIES

    async def health_check(self) -> AdapterInfo:
        """Return a snapshot of the adapter's current radio-backed health.

        ``healthy`` — started and the backend radio reports ready;
        ``degraded`` — started but the radio is not ready or the backend
        process ended; ``unknown`` — not yet started.
        """
        return self._health_info()

    def _radio_ready(self) -> bool:
        """Whether the latest radio_state reported a working idle radio."""
        transport = self._transport
        if transport is None or transport.radio_state is None:
            return False
        return bool(transport.radio_state.ready)

    def _radio_reason(self) -> str | None:
        transport = self._transport
        if transport is None or transport.radio_state is None:
            return None
        return transport.radio_state.reason

    def _health_info(self) -> AdapterInfo:
        if self._started and self._transport is not None and self._transport.running:
            health = "healthy" if self._radio_ready() else "degraded"
        elif self._started:
            health = "degraded"
        else:
            health = "unknown"
        self._last_health = health
        return AdapterInfo(
            adapter_id=self.adapter_id,
            platform=self.platform,
            role=self.role,
            version=_ADAPTER_VERSION,
            capabilities=self._capabilities,
            health=health,
        )

    def _report_native_health(self, epoch: int) -> None:
        """Keep native diagnostics current and notify only this lifetime."""
        if epoch != self._health_lifecycle_epoch or not self._started:
            return
        info = self._health_info()
        report = getattr(self.ctx, "report_health", None)
        if report is not None:
            try:
                report(info)
            except Exception as exc:
                if self.ctx is not None:
                    self.ctx.logger.warning(
                        "BitchatAdapter %s: health notification failed (%s)",
                        self.adapter_id,
                        type(exc).__name__,
                    )

    # -- Lifecycle ----------------------------------------------------------

    async def start(self, ctx: AdapterContext) -> None:
        """Spawn the backend subprocess and begin receiving events.

        Idempotent: calling start on an already-started adapter is a no-op.

        Startup is honest about radio state: the backend handshake
        (``hello`` plus one ``radio_state`` observation) completes the
        start even when the radio is not ready — a controller failure is
        a ``degraded`` adapter, not a failed startup, so background
        recovery stays possible without restarting MEDRE.

        Raises
        ------
        BitchatConnectionError
            If the backend cannot spawn, exits before the handshake, or
            the handshake exceeds the configured startup budget.
        RuntimeError
            If a start is already in flight or a previous lifecycle
            still holds a transport.
        """
        if self._started:
            return
        if self._starting:
            raise RuntimeError("bitchat adapter startup is already in progress")
        if self._transport is not None:
            raise RuntimeError(
                "bitchat adapter still holds a backend transport from an "
                "earlier start; call stop() before starting again"
            )

        self._last_health = None
        self._health_lifecycle_epoch += 1
        self._reset_inbound_counters()
        self.ctx = ctx
        self._starting = True

        epoch = self._callback_admission_epoch
        transport: BitchatSubprocessTransport | None = None
        try:
            transport = BitchatSubprocessTransport(
                command=self._config.effective_backend_command(),
                logger=ctx.logger,
                on_message=self._on_message,
                on_hello=self._on_hello,
                on_radio_state=lambda state: self._on_radio_state(epoch, state),
                on_send_result=self._on_late_send_result,
                on_protocol_error=self._on_protocol_error,
            )
            self._transport = transport
            await transport.start(self._config.startup_timeout_seconds)
        except asyncio.CancelledError:
            self._starting = False
            raise
        except Exception:
            # Startup owns exactly what it installed: retire the child so
            # no radio-owning process outlives a failed start.
            self._starting = False
            if transport is not None and self._transport is transport:
                try:
                    await transport.stop(
                        shutdown_timeout=self._config.shutdown_timeout_seconds
                    )
                except Exception:
                    pass
                self._transport = None
                self._started = False
                self.ctx = None
                self._start_time = None
            raise

        if epoch != self._callback_admission_epoch:
            raise asyncio.CancelledError("bitchat startup was stopped or superseded")

        self._mark_started(ctx)
        self._started = True
        self._starting = False
        self._report_native_health(epoch)
        ctx.logger.info(
            "BitchatAdapter %s started (mode=%s, ready=%s)",
            self.adapter_id,
            self._config.connection_type,
            self._radio_ready(),
        )

    async def stop(self, timeout: float = 5.0) -> None:
        """Shut the backend down through the contract.

        Idempotent. Sends ``shutdown``, awaits ``goodbye`` with
        ``radio_released``, then drains publication tasks. Deferred sends
        still awaiting a terminal result are reported ``abandoned`` so
        core never keeps an unfinalizable attempt.
        """
        if not self._started and self._transport is None:
            return

        self._started = False
        self._starting = False
        self._start_time = None
        self._last_health = None
        self._health_lifecycle_epoch += 1

        await self._drain_background_tasks(timeout)

        self._callback_admission_epoch += 1
        self._pending_callback_admissions = 0

        if self._transport is not None:
            shutdown_budget = min(float(timeout), self._config.shutdown_timeout_seconds)
            try:
                await self._transport.stop(shutdown_timeout=shutdown_budget)
            except BitchatConnectionError as exc:
                if self.ctx is not None:
                    self.ctx.logger.warning(
                        "BitchatAdapter %s: backend shutdown was not clean (%s)",
                        self.adapter_id,
                        exc,
                    )
            self._transport = None

        abandoned_feedback = self._fail_abandoned_deferred_sends()
        if abandoned_feedback:
            await asyncio.wait(abandoned_feedback, timeout=max(0.0, timeout))
        self._inbound_dedup.clear()
        if self.ctx is not None:
            self.ctx.logger.info("BitchatAdapter %s stopped", self.adapter_id)

    def _reset_inbound_counters(self) -> None:
        """Zero every lifecycle-scoped counter and admission gate."""
        self._messages_seen = 0
        self._messages_relayed = 0
        self._messages_gossip_ignored = 0
        self._own_echoes_suppressed = 0
        self._empty_text_ignored = 0
        self._malformed_key_ignored = 0
        self._inbound_published = 0
        self._dedup_suppressed = 0
        self._callback_admission_epoch += 1
        self._pending_callback_admissions = 0
        self._producer_scheduled_count = 0
        self._producer_overflow_count = 0
        self._producer_cancelled_before_admission_count = 0
        self._last_overflow_warning_at = float("-inf")
        self._inbound_dedup.clear()
        self._deferred_by_request.clear()

    # -- Backend callbacks --------------------------------------------------

    def _on_hello(self, hello: HelloInfo) -> None:
        """Bind echo suppression to the backend's reported node identity."""
        self._gate.set_own_peer_id(hello.peer_id)

    def _on_radio_state(self, epoch: int, state: RadioState) -> None:
        """Track honest radio readiness and refresh health reporting."""
        del state  # introspection reads the transport snapshot directly
        if self.ctx is not None and self._started:
            self.ctx.logger.info(
                "BitchatAdapter %s: radio_state ready=%s",
                self.adapter_id,
                self._radio_ready(),
            )
        self._report_native_health(epoch)

    def _on_protocol_error(self, detail: str) -> None:
        """Account a refused backend line without ever crashing."""
        if self.ctx is not None:
            self.ctx.logger.warning(
                "BitchatAdapter %s: refused backend line (%s)",
                self.adapter_id,
                detail,
            )

    def _on_message(self, event: MessageEvent) -> None:
        """Process one backend ``message`` frame (synchronous callback).

        Gates by provenance, own-echo, and body shape; dedups by the
        backend's stable key; reserves a bounded callback slot; schedules
        the bounded publication task. A refused packet never commits a
        dedup key, so the mesh's repeat delivery re-admits it once
        capacity frees.
        """
        if not self._started or self.ctx is None:
            return

        self._messages_seen += 1
        classification = self._gate.classify(event)
        if classification.action != "relay":
            if classification.reason == REASON_GOSSIP:
                self._messages_gossip_ignored += 1
            elif classification.reason == REASON_OWN_ECHO:
                self._own_echoes_suppressed += 1
            elif classification.reason == REASON_EMPTY_TEXT:
                self._empty_text_ignored += 1
            elif classification.reason == REASON_MALFORMED:
                self._malformed_key_ignored += 1
            return
        self._messages_relayed += 1

        if event.key in self._inbound_dedup:
            self._inbound_dedup.move_to_end(event.key)
            self._dedup_suppressed += 1
            return

        if not self._reserve_callback_slot():
            self._refuse_callback_admission()
            return

        token = self._commit_dedup_key(event.key)
        publication_started = False
        epoch = self._callback_admission_epoch
        context = self.ctx

        async def publish() -> None:
            nonlocal publication_started
            publication_started = True
            await self._publish_message(event, token)

        try:
            task = asyncio.create_task(publish())
        except Exception:
            self._release_callback_slot()
            self._release_dedup_key(event.key, token)
            raise

        def retire(done: asyncio.Task[Any]) -> None:
            self._background_tasks.discard(done)
            if epoch == self._callback_admission_epoch:
                self._release_callback_slot()
            if done.cancelled() and not publication_started:
                if epoch == self._callback_admission_epoch:
                    self._producer_cancelled_before_admission_count += 1
                self._report_producer_pressure(
                    "cancelled_before_admission", context=context
                )

        task.add_done_callback(retire)
        self._background_tasks.add(task)
        self._producer_scheduled_count += 1
        self._report_producer_pressure("scheduled")

    async def _publish_message(self, event: MessageEvent, token: object) -> None:
        """Decode and publish one relay-classified message.

        A publish failure releases the provisional dedup reservation so a
        repeated delivery of the same native key is not suppressed. Once
        ``publish_inbound`` returns the identity is durable and the key
        stays committed.
        """
        canonical: CanonicalEvent | None = None
        try:
            canonical = self._codec.decode(event, own_peer_id=self._gate.own_peer_id)
        except Exception:
            if self.ctx is not None:
                self.ctx.logger.exception(
                    "BitchatAdapter %s: error decoding backend message",
                    self.adapter_id,
                )
            self._release_dedup_key(event.key, token)
            return
        try:
            await self.publish_inbound(canonical)
        except asyncio.CancelledError:
            self._release_dedup_key(event.key, token)
            raise
        except Exception:
            if self.ctx is not None:
                self.ctx.logger.exception(
                    "BitchatAdapter %s: error publishing inbound event",
                    self.adapter_id,
                )
            self._release_dedup_key(event.key, token)
            return
        if self.ctx is not None and self._started:
            self._inbound_published += 1

    # -- Bounded admission --------------------------------------------------

    def _reserve_callback_slot(self) -> bool:
        """Non-blocking bounded-admission check on the owner loop."""
        if self._pending_callback_admissions >= (
            self._config.max_pending_ingress_callbacks
        ):
            return False
        self._pending_callback_admissions += 1
        return True

    def _release_callback_slot(self) -> None:
        if self._pending_callback_admissions > 0:
            self._pending_callback_admissions -= 1

    def _commit_dedup_key(self, key: str) -> object:
        """Commit a dedup key with an opaque ownership token."""
        token: object = object()
        self._inbound_dedup[key] = token
        if len(self._inbound_dedup) > _DEDUP_MAX_SIZE:
            self._inbound_dedup.popitem(last=False)
        return token

    def _release_dedup_key(self, key: str, token: object | None) -> bool:
        """Release a provisional reservation only when still owned."""
        if token is not None and self._inbound_dedup.get(key) is token:
            del self._inbound_dedup[key]
            return True
        return False

    def _refuse_callback_admission(self) -> None:
        """Account a producer-side refusal; the identity stays retryable."""
        self._producer_overflow_count += 1
        self._report_producer_pressure("overflow", reason="callback_capacity")
        if self.ctx is not None:
            now = _time.monotonic()
            if now - self._last_overflow_warning_at >= _OVERFLOW_WARNING_INTERVAL:
                self._last_overflow_warning_at = now
                self.ctx.logger.warning(
                    "BitchatAdapter %s: ingress callback capacity full; "
                    "message refused without admission (pending=%d, limit=%d, "
                    "total_refused=%d)",
                    self.adapter_id,
                    self._pending_callback_admissions,
                    self._config.max_pending_ingress_callbacks,
                    self._producer_overflow_count,
                )

    def _report_producer_pressure(
        self,
        outcome: str,
        *,
        count: int = 1,
        reason: str | None = None,
        context: AdapterContext | None = None,
    ) -> None:
        """Report content-free producer pressure through the core seam."""
        ctx = context if context is not None else self.ctx
        sink = getattr(ctx, "report_producer_pressure", None)
        if sink is None or ProducerPressureReport is None:
            return
        try:
            sink(
                ProducerPressureReport(
                    self.adapter_id, outcome, count=count, reason=reason
                )
            )
        except Exception as exc:
            if ctx is not None:
                ctx.logger.debug(
                    "BitchatAdapter %s: producer pressure report rejected (%s)",
                    self.adapter_id,
                    type(exc).__name__,
                )

    # -- Outbound delivery --------------------------------------------------

    async def deliver(self, result: RenderingResult) -> AdapterHandoffResult:
        """Deliver one rendered payload through ``send_public``.

        The *result.payload* is expected to be a bitchat-ready content
        dict already rendered by
        :class:`~medre.adapters.bitchat.renderer.BitchatRenderer`
        (``{"text": ..., "channel": ...}``).

        The call waits the configured budget for one terminal
        ``send_result`` and maps it per the contract: ``sent_local`` is a
        completed local BLE handoff; ``no_link``/``no_radio``/``overflow``
        /``partial``/``uncertain`` are honest transient failures;
        ``too_large``/``invalid`` are permanent payload refusals. When the
        budget expires with only ``queued`` admission proven, the delivery
        is accepted under the deferred contract — which requires immutable
        attempt provenance and an installed ``report_delivery_feedback``
        sink; without them the budget expiry raises a transient send
        error and core's own retry policy owns the redelivery.

        Raises
        ------
        AdapterPermanentError
            Non-RenderingResult input, malformed payload, channel
            mismatch, core-bound delivery without its native handoff
            grant, or a backend payload refusal (``too_large`` /
            ``invalid``).
        AdapterSendError
            Backend not running, refused submission, budget expiry
            without deferrable provenance, or a terminal non-handoff
            send state.
        asyncio.CancelledError
            Propagates without swallowing task cancellation.
        """
        if not isinstance(result, RenderingResult):
            raise AdapterPermanentError(
                f"BitchatAdapter.deliver() accepts RenderingResult only, "
                f"got {type(result).__name__}. Use simulate_inbound() for "
                f"the inbound path."
            )
        if result.radio_plan is not None:
            raise AdapterPermanentError(
                "bitchat public text is one send_public per message; radio "
                "plans require core-owned packet dispatch this adapter does "
                "not implement"
            )

        payload = result.payload
        if not isinstance(payload, dict):
            raise AdapterPermanentError("bitchat rendered content must be a dict")
        text = payload.get("text")
        if not isinstance(text, str):
            raise AdapterPermanentError("bitchat rendered text must be a string")
        channel = payload.get("channel")
        if channel is None:
            channel = self._config.channel
        if result.target_adapter != self.adapter_id:
            raise AdapterPermanentError("bitchat rendered adapter differs from target")
        if result.target_channel not in (None, self._config.channel):
            raise AdapterPermanentError("bitchat rendered channel differs from target")
        if channel != self._config.channel:
            raise AdapterPermanentError(
                f"bitchat serves only the {self._config.channel!r} public "
                f"mesh room; refusing {channel!r}"
            )

        # Core-bound delivery carries durable attempt provenance; validate
        # the binding so deferred completion can never finalize against a
        # foreign target. (The one-use ``before_native_send`` grant is a
        # radio-plan dispatch concern; bitchat public text is one
        # ``send_public`` per message and does not implement radio plans.)
        if result.attempt_provenance is not None:
            if DeliveryAttemptProvenance is None or not isinstance(
                result.attempt_provenance, DeliveryAttemptProvenance
            ):
                raise AdapterPermanentError(
                    "bitchat attempt provenance must be " "DeliveryAttemptProvenance"
                )
            if result.attempt_provenance.target_adapter != self.adapter_id:
                raise AdapterPermanentError(
                    "core-bound bitchat adapter differs from durable target"
                )
            if (result.attempt_provenance.target_channel or None) != (
                result.target_channel or None
            ):
                raise AdapterPermanentError(
                    "core-bound bitchat channel differs from durable target"
                )

        transport = self._transport
        if transport is None or not self._started or not transport.running:
            raise AdapterSendError("bitchat backend is not running", transient=True)

        if result.before_native_send is not None:
            await result.before_native_send()

        self._sends_submitted += 1
        try:
            request_id = await transport.send_public(text)
        except asyncio.CancelledError:
            raise
        except BitchatSendError as exc:
            self._sends_failed += 1
            if exc.transient:
                raise AdapterSendError(str(exc), transient=True) from exc
            raise AdapterPermanentError(str(exc)) from exc

        try:
            send_result = await transport.wait_send(
                request_id, self._config.send_result_timeout_seconds
            )
        except asyncio.TimeoutError:
            return await self._defer_or_fail_on_budget(result, request_id, channel)
        except asyncio.CancelledError:
            raise
        except BitchatSendError as exc:
            self._sends_failed += 1
            if exc.transient:
                raise AdapterSendError(str(exc), transient=True) from exc
            raise AdapterPermanentError(str(exc)) from exc

        return self._map_terminal_result(send_result, channel)

    def _map_terminal_result(
        self, send_result: SendResult, channel: str
    ) -> AdapterHandoffResult:
        """Map one terminal ``send_result`` onto the closed handoff contract."""
        state = send_result.state
        if state == "sent_local":
            self._sends_completed_local += 1
            return AdapterHandoffResult(
                native_message_id=send_result.key,
                native_channel_id=channel,
                confirmation_level="local_transport",
                note=(
                    "completed local BLE handoff on links: "
                    + (", ".join(send_result.links) if send_result.links else "unknown")
                ),
                metadata={
                    "bitchat": {
                        "schema_version": BITCHAT_NATIVE_SCHEMA_VERSION,
                        "send_state": state,
                        "links": list(send_result.links),
                    }
                },
            )
        self._sends_failed += 1
        self._send_failure_states[state] = self._send_failure_states.get(state, 0) + 1
        if state in ("too_large", "invalid"):
            raise AdapterPermanentError(
                f"backend refused the send ({state}); the payload can never "
                "be admitted"
            )
        if state == "no_link":
            raise AdapterSendError(
                "no link writer took any frame; no mesh peer received the "
                "send (send_result no_link)",
                transient=True,
            )
        if state == "no_radio":
            raise AdapterSendError(
                "no radio attached; the backend cannot send (send_result " "no_radio)",
                transient=True,
            )
        if state == "overflow":
            raise AdapterSendError(
                "backend send capacity is full (send_result overflow)",
                transient=True,
            )
        if state == "partial":
            raise AdapterSendError(
                "some frames may have been written with no common link "
                "generation confirmed (send_result partial)",
                transient=True,
            )
        # uncertain — shutdown or writer failure prevented a terminal BLE
        # result.
        raise AdapterSendError(
            "backend could not reach a terminal BLE result " "(send_result uncertain)",
            transient=True,
        )

    async def _defer_or_fail_on_budget(
        self,
        result: RenderingResult,
        request_id: str,
        channel: str,
    ) -> AdapterHandoffResult:
        """Budget expiry: defer when provable, otherwise fail honestly."""
        provenance = result.attempt_provenance
        sink = (
            getattr(self.ctx, "report_delivery_feedback", None)
            if self.ctx is not None
            else None
        )
        if provenance is None or sink is None:
            self._sends_failed += 1
            raise AdapterSendError(
                "no terminal send result within the configured budget and "
                "the delivery cannot be deferred without attempt provenance "
                "and a feedback sink",
                transient=True,
            )
        if DeliveryAttemptProvenance is not None and not isinstance(
            provenance, DeliveryAttemptProvenance
        ):
            raise AdapterPermanentError(
                "bitchat attempt provenance must be DeliveryAttemptProvenance"
            )
        self._sends_deferred += 1
        self._deferred_by_request[request_id] = provenance
        return AdapterHandoffResult(
            disposition="deferred",
            native_channel_id=channel,
            confirmation_level="local_queue",
            note=(
                "send admitted to the backend outbound lane; terminal "
                "send_result will be reported through delivery feedback"
            ),
            metadata={
                "bitchat": {
                    "schema_version": BITCHAT_NATIVE_SCHEMA_VERSION,
                    "send_state": "queued",
                }
            },
        )

    def _on_late_send_result(self, send_result: SendResult) -> None:
        """Finalize deferred work when its terminal result arrives late.

        Called by the transport for send results no synchronous waiter
        claimed. The request must have been accepted for deferred hand-off
        during budget expiry; anything else is an unclaimed result for a
        send that already reported its outcome and is counted only.
        """
        provenance = self._deferred_by_request.pop(send_result.request_id, None)
        if provenance is None:
            return
        sink = (
            getattr(self.ctx, "report_delivery_feedback", None)
            if self.ctx is not None
            else None
        )
        if sink is None:
            return
        self._deferred_finalized += 1
        if send_result.state == "sent_local":
            self._sends_completed_local += 1
            handoff = AdapterHandoffResult(
                native_message_id=send_result.key,
                native_channel_id=self._config.channel,
                confirmation_level="local_transport",
                note="deferred send completed local BLE handoff",
                metadata={
                    "bitchat": {
                        "schema_version": BITCHAT_NATIVE_SCHEMA_VERSION,
                        "send_state": send_result.state,
                        "links": list(send_result.links),
                    }
                },
            )
            feedback = DeferredHandoffCompleted(
                attempt_provenance=provenance, handoff=handoff
            )
        else:
            self._sends_failed += 1
            self._send_failure_states[send_result.state] = (
                self._send_failure_states.get(send_result.state, 0) + 1
            )
            feedback = DeferredHandoffFailed(
                attempt_provenance=provenance,
                outcome=(
                    "permanent_failed"
                    if send_result.state in ("too_large", "invalid")
                    else "exhausted"
                ),
                error=f"send_result {send_result.state}",
            )
        try:
            feedback_task = asyncio.ensure_future(sink(feedback))
        except Exception:
            return

        def _contain(done: asyncio.Task[Any]) -> None:
            self._background_tasks.discard(done)
            if done.cancelled() or done.exception() is None:
                return
            self._logger.warning(
                "BitchatAdapter %s: delivery feedback sink rejected a "
                "deferred finalization (%s)",
                self.adapter_id,
                type(done.exception()).__name__,
            )

        feedback_task.add_done_callback(_contain)
        self._background_tasks.add(feedback_task)

    def _fail_abandoned_deferred_sends(self) -> list[asyncio.Task[None]]:
        """Report deferred sends still pending at stop as ``abandoned``."""
        sink = (
            getattr(self.ctx, "report_delivery_feedback", None)
            if self.ctx is not None
            else None
        )
        tasks: list[asyncio.Task[None]] = []
        while self._deferred_by_request:
            request_id, provenance = self._deferred_by_request.popitem()
            self._sends_failed += 1
            if sink is None:
                continue
            feedback_task = asyncio.ensure_future(
                sink(
                    DeferredHandoffFailed(
                        attempt_provenance=provenance,
                        outcome="abandoned",
                        error="adapter stopped with the send still in flight",
                    )
                )
            )
            feedback_task.add_done_callback(_contain_feedback_exception)
            tasks.append(feedback_task)
        return tasks

    # -- Inbound simulation (tests and smoke) --------------------------------

    async def simulate_inbound(self, event: MessageEvent) -> None:
        """Drive one backend message through the same inbound path.

        Classification, dedup, decode, and publish behave exactly as for
        a live callback, but the publication is performed inline and
        awaited so tests observe the event deterministically. The dedup
        key commits after a successful publish, mirroring the async
        path's durability rule. Refused post-stop calls keep the family
        lifecycle rule.
        """
        if self.ctx is None:
            raise RuntimeError(
                f"Adapter {self.adapter_id!r} has not been started; "
                "call start() before simulate_inbound()."
            )
        if not self._started:
            return

        self._messages_seen += 1
        classification = self._gate.classify(event)
        if classification.action != "relay":
            if classification.reason == REASON_GOSSIP:
                self._messages_gossip_ignored += 1
            elif classification.reason == REASON_OWN_ECHO:
                self._own_echoes_suppressed += 1
            elif classification.reason == REASON_EMPTY_TEXT:
                self._empty_text_ignored += 1
            elif classification.reason == REASON_MALFORMED:
                self._malformed_key_ignored += 1
            return
        self._messages_relayed += 1

        if event.key in self._inbound_dedup:
            self._inbound_dedup.move_to_end(event.key)
            self._dedup_suppressed += 1
            return

        canonical = self._codec.decode(event, own_peer_id=self._gate.own_peer_id)
        await self.publish_inbound(canonical)
        self._inbound_published += 1
        self._commit_dedup_key(event.key)

    # -- Diagnostics --------------------------------------------------------

    def diagnostics(self) -> dict[str, Any]:
        """Return JSON-safe, content-free adapter diagnostics."""
        transport = self._transport
        radio_state = transport.radio_state if transport is not None else None
        base: dict[str, Any] = {
            "adapter_id": self.adapter_id,
            "platform": self.platform,
            "started": self._started,
            "mode": self._config.connection_type,
            "health": self._last_health,
            "health_lifecycle_epoch": self._health_lifecycle_epoch,
            "channel": self._config.channel,
            "messages_seen": self._messages_seen,
            "messages_relayed": self._messages_relayed,
            "messages_gossip_ignored": self._messages_gossip_ignored,
            "own_echoes_suppressed": self._own_echoes_suppressed,
            "empty_text_ignored": self._empty_text_ignored,
            "malformed_key_ignored": self._malformed_key_ignored,
            "dedup_suppressed": self._dedup_suppressed,
            "inbound_published": self._inbound_published,
            "pending_ingress_callbacks": self._pending_callback_admissions,
            "max_pending_ingress_callbacks": (
                self._config.max_pending_ingress_callbacks
            ),
            "producer_scheduled": self._producer_scheduled_count,
            "producer_overflow": self._producer_overflow_count,
            "producer_cancelled_before_admission": (
                self._producer_cancelled_before_admission_count
            ),
            "sends_submitted": self._sends_submitted,
            "sends_completed_local": self._sends_completed_local,
            "sends_deferred": self._sends_deferred,
            "sends_deferred_finalized": self._deferred_finalized,
            "sends_failed": self._sends_failed,
            "send_failure_states": dict(self._send_failure_states),
            "backend_running": transport.running if transport else False,
            "backend_protocol_error_count": (
                transport.protocol_error_count if transport else 0
            ),
            "backend_returncode": transport.returncode if transport else None,
            "radio_ready": self._radio_ready(),
            "radio_reason": self._radio_reason(),
        }
        if radio_state is not None:
            base["radio_links"] = len(radio_state.links)
            base["radio_neighbors"] = len(radio_state.neighbors)
            base["radio_stats"] = dict(radio_state.stats)
        return base

    def startup_info(self) -> dict[str, object]:
        """Report held node-identity facts for core's startup block.

        Pure read of the backend ``hello`` snapshot the adapter already
        holds. The peer id is a published mesh identifier, not key
        material.
        """
        transport = self._transport
        hello = transport.hello if transport is not None else None
        if hello is None:
            return {"rows": []}
        identity: list[dict[str, object]] = [
            {"name": "peer_id", "value": hello.peer_id, "label": "peer"}
        ]
        if hello.nickname:
            identity.append(
                {"name": "nickname", "value": hello.nickname, "label": "name"}
            )
        return {"rows": [identity]}

    # -- Codec access -------------------------------------------------------

    def get_codec(self) -> BitchatCodec:
        """Return the adapter's codec."""
        return self._codec

    # -- Background tasks ---------------------------------------------------

    async def _drain_background_tasks(self, timeout: float = 5.0) -> None:
        """Cancel and await all tracked background tasks."""
        tasks = set(self._background_tasks)
        for task in tasks:
            task.cancel()
        if tasks:
            _, abandoned = await asyncio.wait(tasks, timeout=max(0.0, timeout))
            if abandoned and self.ctx is not None:
                self.ctx.logger.warning(
                    "BitchatAdapter %s: %d inbound publications did not "
                    "stop within the drain budget",
                    self.adapter_id,
                    len(abandoned),
                )
        self._background_tasks.clear()


def _contain_feedback_exception(done: asyncio.Task[Any]) -> None:
    """Contain feedback sink failures; core owns lifecycle authority."""
    if done.cancelled() or done.exception() is None:
        return
    _logger.warning(
        "delivery feedback sink rejected a deferred finalization (%s)",
        type(done.exception()).__name__,
    )
