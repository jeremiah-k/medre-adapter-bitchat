"""bitchat transport adapter for the MEDRE framework.

:class:`BitchatAdapter` owns one Witchat headless backend subprocess and
bridges public mesh text and opt-in files between the backend and the
MEDRE canonical event stream.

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
``overflow``                            no local handoff
``send_result`` ``partial``/``uncertain`` ``AdapterPermanentError`` — a
                                         complete handoff is unconfirmed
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
                                         unconfirmed or invalid sends →
                                         ``permanent_failed``; definite
                                         transport failures → ``exhausted``).
                                         A send requires attempt provenance
                                         and a feedback sink before submission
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
from collections.abc import Awaitable, Callable
from dataclasses import replace
from functools import partial
from typing import Any, cast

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
    DeliveryFeedback,
)
from medre.core.ingress import InboundAttachmentContent
from medre.core.ingress.content import (
    AttachmentContentUnavailableError,
    AttachmentTransferPermitTimeoutError,
)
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
from medre.adapters.bitchat.errors import BitchatSendError
from medre.adapters.bitchat.event_shape import BITCHAT_NATIVE_SCHEMA_VERSION
from medre.adapters.bitchat.feedback import TerminalFeedbackJournal
from medre.adapters.bitchat.limits import PUBLIC_TEXT_BYTES
from medre.adapters.bitchat.packet_classifier import (
    REASON_AUTHORSHIP_FAILED,
    REASON_EMPTY_TEXT,
    REASON_GOSSIP,
    REASON_MALFORMED,
    REASON_OWN_ECHO,
    BitchatMessageGate,
)
from medre.adapters.bitchat.protocol import (
    FileEvent,
    HelloInfo,
    MessageEvent,
    RadioState,
    SendResult,
)
from medre.adapters.bitchat.transport import BitchatSubprocessTransport, SendCancelled
from medre.config.adapters.bitchat import BitchatConfig

_ADAPTER_VERSION = "0.3.5"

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
_BITCHAT_FILE_CAPABILITIES = replace(_BITCHAT_CAPABILITIES, attachments=True)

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
        self._stop_task: asyncio.Task[None] | None = None
        self._feedback_tasks: set[asyncio.Future[Any]] = set()
        self._feedback_journal: TerminalFeedbackJournal | None = None

        # Inbound counters (reset on restart).
        self._messages_seen: int = 0
        self._messages_relayed: int = 0
        self._messages_gossip_ignored: int = 0
        self._own_echoes_suppressed: int = 0
        self._authorship_failures_ignored: int = 0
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

        self._inbound_dedup: OrderedDict[str, None] = OrderedDict()
        self._pending_publications: dict[str, object] = {}

        # Outbound accounting.
        self._sends_submitted: int = 0
        self._sends_completed_local: int = 0
        self._sends_deferred: int = 0
        self._sends_failed: int = 0
        self._send_failure_states: dict[str, int] = {}
        self._deferred_by_request: dict[str, Any] = {}
        self._deferred_finalized: int = 0
        self._deferred_feedback_rejected: int = 0
        self._deferred_feedback_unconfirmed: int = 0

        # Health snapshot.
        self._last_health: str | None = None
        self._health_lifecycle_epoch: int = 0

        # Readiness logging state: the lifetime epoch and readiness value of
        # the last radio_state report that logged at INFO. A new lifetime
        # (bumped ``_health_lifecycle_epoch``) resets the state implicitly.
        self._radio_log_epoch: int | None = None
        self._radio_log_ready: bool | None = None

    # -- Capabilities and health --------------------------------------------

    @property
    def _capabilities(self) -> AdapterCapabilities:
        """Report the honest public-broadcast capability set."""
        return (
            _BITCHAT_FILE_CAPABILITIES
            if self._public_file_limit()
            else _BITCHAT_CAPABILITIES
        )

    def _public_file_limit(self) -> int | None:
        transport = self._transport
        hello = (
            transport.hello
            if self._started and transport is not None and transport.running
            else None
        )
        return hello.public_file_max_bytes if isinstance(hello, HelloInfo) else None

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
        if transport is None or not transport.running or transport.radio_state is None:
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
        if self._starting or self._stop_task is not None:
            raise RuntimeError(
                "bitchat adapter lifecycle change is already in progress"
            )
        if self._started:
            return
        if self._feedback_tasks:
            raise RuntimeError(
                "bitchat adapter still holds terminal feedback callbacks"
            )
        if self._transport is not None:
            if self._transport.owns_backend:
                raise RuntimeError("bitchat adapter still holds a backend transport")
            self._transport = None

        self._last_health = None
        self._health_lifecycle_epoch += 1
        self._reset_inbound_counters()
        self.ctx = ctx
        self._starting = True
        epoch = self._callback_admission_epoch
        health_epoch = self._health_lifecycle_epoch
        transport: BitchatSubprocessTransport | None = None
        try:
            previous_journal = self._feedback_journal
            if previous_journal is not None:
                closed = await previous_journal.close()
                if epoch != self._callback_admission_epoch:
                    raise asyncio.CancelledError(
                        "bitchat startup was stopped or superseded"
                    )
                if not closed:
                    raise RuntimeError(
                        "bitchat still owns uncheckpointed terminal evidence"
                    )
                self._feedback_journal = None
            self._mark_started(ctx)
            transport = BitchatSubprocessTransport(
                command=self._config.effective_backend_command(),
                logger=ctx.logger,
                on_message=self._on_message,
                on_hello=self._on_hello,
                on_radio_state=lambda state: self._on_radio_state(health_epoch, state),
                on_send_result=self._on_late_send_result,
                on_protocol_error=self._on_protocol_error,
                on_exited=lambda _: self._on_backend_exit(health_epoch),
            )
            self._transport = transport
            sink = ctx.report_delivery_feedback
            if (
                ctx.load_checkpoint is not None
                and ctx.commit_checkpoint is not None
                and sink is not None
            ):
                journal = TerminalFeedbackJournal(
                    ctx, partial(self._report_terminal_feedback, sink)
                )
                self._feedback_journal = journal
                async with asyncio.timeout(self._config.startup_timeout_seconds):
                    await journal.load()
                try:
                    async with asyncio.timeout(1.0):
                        await journal.flush()
                except TimeoutError:
                    ctx.logger.warning(
                        "Bitchat terminal feedback recovery continues in the background"
                    )
                if epoch != self._callback_admission_epoch:
                    raise asyncio.CancelledError(
                        "bitchat startup was stopped or superseded"
                    )
            await transport.start(self._config.startup_timeout_seconds)
        except (asyncio.CancelledError, Exception):
            if (
                epoch == self._callback_admission_epoch
                and self._stop_task is None
                and self._transport is transport
            ):
                if transport is None or not transport.owns_backend:
                    self._transport = None
                self.ctx = None
                self._start_time = None
                if self._feedback_journal is not None:
                    if await self._feedback_journal.close():
                        self._feedback_journal = None
                self._starting = False
            raise

        if epoch != self._callback_admission_epoch or self._stop_task is not None:
            raise asyncio.CancelledError("bitchat startup was stopped or superseded")

        self._started = True
        self._starting = False
        self._report_native_health(health_epoch)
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
        if self._stop_task is None:
            if (
                not self._started
                and not self._starting
                and self._transport is None
                and self._feedback_journal is None
            ):
                return
            if self._transport is not None:
                self._transport.close_admission()
            self._stop_task = asyncio.create_task(
                self._stop_backend(max(0.0, timeout)), name="bitchat-adapter-stop"
            )
        await asyncio.shield(self._stop_task)

    async def _stop_backend(self, timeout: float) -> None:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        self._started = False
        self._start_time = None
        self._last_health = None
        self._health_lifecycle_epoch += 1
        self._callback_admission_epoch += 1
        try:
            for task in self._background_tasks:
                task.cancel()
            try:
                if self._transport is not None:
                    await self._transport.stop(
                        shutdown_timeout=min(
                            timeout, self._config.shutdown_timeout_seconds
                        )
                    )
            finally:
                self._fail_abandoned_deferred_sends()
                tasks = self._background_tasks | self._feedback_tasks
                if tasks:
                    _, pending = await asyncio.wait(
                        tasks, timeout=max(0.0, deadline - loop.time())
                    )
                    if pending and self.ctx is not None:
                        self.ctx.logger.warning(
                            "bitchat adapter stop budget expired with %d callbacks pending",
                            len(pending),
                        )
        finally:
            if self._feedback_journal is not None:
                closed = await self._feedback_journal.close(
                    timeout=max(0.0, deadline - loop.time())
                )
                if closed and not self._feedback_tasks:
                    self._feedback_journal = None
                else:
                    # Late callbacks may still stage evidence. Retain ownership
                    # until the next start confirms its checkpoint.
                    _logger.warning(
                        "Bitchat retains terminal evidence for checkpoint recovery"
                    )
            if self._transport is None or not self._transport.owns_backend:
                self._transport = None
            self._starting = False
            self._pending_callback_admissions = 0
            self._pending_publications.clear()
            self._inbound_dedup.clear()
            self._stop_task = None

    def _reset_inbound_counters(self) -> None:
        """Zero every lifecycle-scoped counter and admission gate."""
        self._messages_seen = 0
        self._messages_relayed = 0
        self._messages_gossip_ignored = 0
        self._own_echoes_suppressed = 0
        self._authorship_failures_ignored = 0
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
        self._pending_publications.clear()
        self._inbound_dedup.clear()
        self._deferred_by_request.clear()

    # -- Backend callbacks --------------------------------------------------

    def _on_hello(self, hello: HelloInfo) -> None:
        """Bind echo suppression to the backend's reported node identity."""
        self._gate.set_own_peer_id(hello.peer_id)

    def _on_radio_state(self, epoch: int, state: RadioState) -> None:
        """Track honest radio readiness and refresh health reporting.

        The first readiness report of a lifetime and every readiness change
        log at INFO; unchanged repeats log at DEBUG so the backend's
        periodic ``radio_state`` heartbeats do not flood the operator log.
        Every callback still refreshes native health for its own lifetime,
        and a stale lifetime (epoch behind ``_health_lifecycle_epoch``)
        neither logs nor refreshes.
        """
        del state  # introspection reads the transport snapshot directly
        if epoch != self._health_lifecycle_epoch:
            return
        ready = self._radio_ready()
        first_or_changed = (
            epoch != self._radio_log_epoch or ready != self._radio_log_ready
        )
        if self.ctx is not None and self._started:
            if first_or_changed:
                self._radio_log_epoch = epoch
                self._radio_log_ready = ready
                self.ctx.logger.info(
                    "BitchatAdapter %s: radio_state ready=%s",
                    self.adapter_id,
                    ready,
                )
            else:
                self.ctx.logger.debug(
                    "BitchatAdapter %s: radio_state ready=%s (unchanged)",
                    self.adapter_id,
                    ready,
                )
        self._report_native_health(epoch)

    def _on_backend_exit(self, health_epoch: int) -> None:
        if health_epoch != self._health_lifecycle_epoch:
            return
        self._report_native_health(health_epoch)
        self._fail_abandoned_deferred_sends()

    def _on_protocol_error(self, detail: str) -> None:
        """Account a refused backend line without ever crashing."""
        if self.ctx is not None:
            self.ctx.logger.warning(
                "BitchatAdapter %s: refused backend line (%s)",
                self.adapter_id,
                detail,
            )

    def _on_message(self, event: MessageEvent | FileEvent) -> None:
        self._schedule_message(event)

    def _schedule_message(
        self, event: MessageEvent | FileEvent
    ) -> asyncio.Task[None] | None:
        """Admit and schedule one backend or simulated message.

        Gates by provenance, own-echo, and body shape; dedups by the
        backend's stable key; reserves a bounded callback slot; schedules
        the bounded publication task. A refused packet never commits a
        dedup key, so the mesh's repeat delivery re-admits it once
        capacity frees.
        """
        if not self._started or self.ctx is None:
            return None

        self._messages_seen += 1
        classification = self._gate.classify(event)
        if classification.action != "relay":
            if classification.reason == REASON_GOSSIP:
                self._messages_gossip_ignored += 1
            elif classification.reason == REASON_OWN_ECHO:
                self._own_echoes_suppressed += 1
            elif classification.reason == REASON_AUTHORSHIP_FAILED:
                self._authorship_failures_ignored += 1
            elif classification.reason == REASON_EMPTY_TEXT:
                self._empty_text_ignored += 1
            elif classification.reason == REASON_MALFORMED:
                self._malformed_key_ignored += 1
            return None
        self._messages_relayed += 1

        if self._suppress_duplicate(event.key):
            return None

        if not self._reserve_callback_slot():
            self._refuse_callback_admission()
            return None

        token = object()
        self._pending_publications[event.key] = token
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
                self._release_dedup_key(event.key, token)
                if epoch == self._callback_admission_epoch:
                    self._producer_cancelled_before_admission_count += 1
                self._report_producer_pressure(
                    "cancelled_before_admission", context=context
                )

        task.add_done_callback(retire)
        self._background_tasks.add(task)
        self._producer_scheduled_count += 1
        self._report_producer_pressure("scheduled")
        return task

    async def _publish_message(
        self, event: MessageEvent | FileEvent, token: object
    ) -> None:
        """Decode and publish one relay-classified message.

        A publish failure releases the provisional dedup reservation so a
        repeated delivery of the same native key is not suppressed. Once
        ``publish_inbound`` returns the identity is durable and the key
        stays committed.
        """
        attachments = self.ctx.attachments if self.ctx is not None else None
        retain_file = attachments is not None and attachments.policy.enabled
        try:
            canonical = self._codec.decode(
                event,
                own_peer_id=self._gate.own_peer_id,
                file_retention_enabled=retain_file,
            )
        except Exception:
            if self.ctx is not None:
                self.ctx.logger.exception(
                    "BitchatAdapter %s: error decoding backend message",
                    self.adapter_id,
                )
            self._release_dedup_key(event.key, token)
            return
        try:
            if isinstance(event, FileEvent):
                content = (
                    InboundAttachmentContent(data=event.data) if retain_file else None
                )
                await self.admit_inbound(canonical, "live", attachment=content)
            else:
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
        self._finish_publication(event.key, token)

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

    def _suppress_duplicate(self, key: str) -> bool:
        if key in self._inbound_dedup:
            self._inbound_dedup.move_to_end(key)
        elif key not in self._pending_publications:
            return False
        self._dedup_suppressed += 1
        return True

    def _finish_publication(self, key: str, token: object) -> None:
        if not self._release_dedup_key(key, token):
            return
        self._inbound_published += 1
        self._inbound_dedup[key] = None
        if len(self._inbound_dedup) > _DEDUP_MAX_SIZE:
            self._inbound_dedup.popitem(last=False)

    def _release_dedup_key(self, key: str, token: object) -> bool:
        if self._pending_publications.get(key) is not token:
            return False
        del self._pending_publications[key]
        return True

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
        """Deliver one rendered text or file operation through the backend.

        The *result.payload* is expected to be a bitchat-ready content
        dict already rendered by
        :class:`~medre.adapters.bitchat.renderer.BitchatRenderer`
        and bound to the exact destination and attempt.

        Before submission, require immutable attempt provenance and an
        installed delivery-feedback sink. Within the send budget,
        ``sent_local`` establishes a completed local BLE handoff.
        ``no_link``, ``no_radio`` and ``overflow`` permit a retry.
        ``partial``, ``uncertain`` and missing admission evidence after
        submission require inspection before replay. An observed ``queued``
        admission can defer the attempt to the delivery-feedback sink.

        Raises
        ------
        AdapterPermanentError
            Non-RenderingResult input, malformed payload, channel
            mismatch, missing or foreign attempt provenance, missing
            feedback sink, permanent backend refusal, or uncertain handoff.
        AdapterSendError
            Backend unavailable before submission, capacity refusal, or a
            terminal result establishing that no writer took a frame.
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
        is_file = payload.get("op") == "send_public_file"
        text = payload.get("text")
        if not is_file and not isinstance(text, str):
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
        # foreign target. The backend owns fragmentation and reports
        # evidence for the whole operation through one request.
        transport = self._transport
        if transport is None or not self._started or not transport.running:
            raise AdapterSendError("bitchat backend is not running", transient=True)

        provenance = result.attempt_provenance
        ctx = self.ctx
        feedback_sink = ctx.report_delivery_feedback if ctx is not None else None
        if provenance is None or feedback_sink is None:
            raise AdapterPermanentError(
                "bitchat delivery requires attempt provenance and a feedback sink"
            )
        if DeliveryAttemptProvenance is None or not isinstance(
            provenance, DeliveryAttemptProvenance
        ):
            raise AdapterPermanentError(
                "bitchat attempt provenance must be DeliveryAttemptProvenance"
            )
        if provenance.target_adapter != self.adapter_id:
            raise AdapterPermanentError(
                "core-bound bitchat adapter differs from durable target"
            )
        if (provenance.target_channel or self._config.channel) != channel:
            raise AdapterPermanentError(
                "core-bound bitchat channel differs from durable target"
            )

        journal = self._feedback_journal
        reservation = journal.reserve(provenance) if journal is not None else None
        if journal is not None and reservation is None:
            raise AdapterSendError(
                "bitchat is retaining unresolved terminal send evidence", transient=True
            )
        defer = False
        try:
            submit = (
                await self._file_submission(transport, result, payload)
                if is_file
                else partial(
                    transport.send_public,
                    cast(str, text),
                    before_submit=result.before_native_send,
                )
            )
            handoff = await self._send_public(
                transport, result, submit, channel, provenance, feedback_sink, journal
            )
            defer = handoff.disposition == "deferred"
            return handoff
        finally:
            if journal is not None and reservation is not None and not defer:
                journal.release(provenance, reservation)

    async def _send_public(
        self,
        transport: BitchatSubprocessTransport,
        result: RenderingResult,
        submit: Callable[[], Awaitable[str]],
        channel: str,
        provenance: DeliveryAttemptProvenance,
        feedback_sink: Callable[[DeliveryFeedback], Awaitable[str | None]],
        journal: TerminalFeedbackJournal | None,
    ) -> AdapterHandoffResult:
        # Attachment loading may suspend across a lifecycle change. The
        # transport owns authorization and admission after pipe backpressure.
        self._require_send_owner(transport)

        loop = asyncio.get_running_loop()
        deadline = loop.time() + self._config.send_result_timeout_seconds
        submission_budget = asyncio.timeout_at(deadline)
        try:
            async with submission_budget:
                request_id = await submit()
        except TimeoutError as exc:
            if not submission_budget.expired():
                raise
            self._sends_failed += 1
            raise AdapterSendError(
                "backend command was not submitted before the send deadline",
                transient=True,
            ) from exc
        except BitchatSendError as exc:
            self._sends_failed += 1
            if exc.transient:
                raise AdapterSendError(str(exc), transient=True) from exc
            raise AdapterPermanentError(str(exc)) from exc

        self._sends_submitted += 1
        try:
            send_result = await transport.wait_send(
                request_id, max(0.0, deadline - loop.time())
            )
        except asyncio.TimeoutError:
            return self._defer_or_fail_on_budget(transport, result, request_id, channel)
        except SendCancelled as exc:
            # Cancellation cannot erase a terminal fact already read from the
            # child, or turn a submitted command into proof of non-delivery.
            terminal = exc.terminal
            feedback: DeferredHandoffCompleted | DeferredHandoffFailed
            if terminal is not None and terminal.state == "sent_local":
                feedback = DeferredHandoffCompleted(
                    attempt_provenance=provenance,
                    handoff=self._map_terminal_result(terminal, channel),
                )
            else:
                feedback = DeferredHandoffFailed(
                    attempt_provenance=provenance,
                    outcome="permanent_failed",
                    error=(
                        "backend send acceptance is unknown after cancellation; "
                        "inspect before replay"
                    ),
                )
            task = self._schedule_feedback(feedback_sink, feedback, journal)
            try:
                async with asyncio.timeout(1.0):
                    await asyncio.shield(task)
            except TimeoutError:
                _logger.warning("cancelled send finalization exceeded its deadline")
            raise
        except BitchatSendError as exc:
            self._sends_failed += 1
            if exc.transient:
                raise AdapterSendError(str(exc), transient=True) from exc
            raise AdapterPermanentError(str(exc)) from exc

        return self._map_terminal_result(send_result, channel)

    def _require_send_owner(self, transport: BitchatSubprocessTransport) -> None:
        if (
            self._transport is not transport
            or not self._started
            or self._stop_task is not None
            or not transport.running
        ):
            raise AdapterSendError("bitchat backend lifecycle changed", transient=True)

    async def _file_submission(
        self,
        transport: BitchatSubprocessTransport,
        result: RenderingResult,
        payload: dict[str, Any],
    ) -> Callable[[], Awaitable[str]]:
        limit = self._public_file_limit()
        if limit is None:
            raise AdapterPermanentError("bitchat backend has no public file support")
        seam = self.ctx.attachments if self.ctx is not None else None
        if seam is None or not seam.policy.enabled:
            raise AdapterPermanentError("attachment_unavailable:policy_disabled")
        content_ref, size = payload.get("content_ref"), payload.get("size_bytes")
        filename, mime_type = payload.get("filename"), payload.get("mime_type")
        if not isinstance(content_ref, str) or type(size) is not int or size <= 0:
            raise AdapterPermanentError(
                "bitchat requires a retained nonempty attachment"
            )
        if (filename is not None and not isinstance(filename, str)) or not isinstance(
            mime_type, str
        ):
            raise AdapterPermanentError("bitchat attachment metadata is invalid")
        bound = min(limit, seam.policy.max_attachment_bytes)
        if size > bound:
            raise AdapterPermanentError(
                "bitchat file exceeds the attachment byte limit"
            )
        try:
            async with seam.permits.acquire():
                async with asyncio.timeout(seam.policy.transfer_timeout_seconds):
                    stored = await seam.content.load_for_event(
                        result.event_id, content_ref
                    )
        except AttachmentContentUnavailableError as exc:
            raise AdapterPermanentError(f"attachment_unavailable:{exc.reason}") from exc
        except (AttachmentTransferPermitTimeoutError, TimeoutError) as exc:
            raise AdapterSendError(
                "bitchat attachment content read timed out", transient=True
            ) from exc
        if stored.size_bytes != size or len(stored.data) != size:
            raise AdapterPermanentError("attachment_unavailable:integrity_failed")
        return partial(
            transport.send_public_file,
            filename=filename,
            mime_type=mime_type,
            data=stored.data,
            before_submit=result.before_native_send,
        )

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
        raise AdapterPermanentError(
            f"backend could not confirm a complete BLE handoff (send_result {state}); "
            "inspect the mesh before replay"
        )

    def _defer_or_fail_on_budget(
        self,
        transport: BitchatSubprocessTransport,
        result: RenderingResult,
        request_id: str,
        channel: str,
    ) -> AdapterHandoffResult:
        """Budget expiry: defer when provable, otherwise fail honestly."""
        provenance = result.attempt_provenance
        if (
            not self._started
            or self._transport is not transport
            or not transport.running
            or provenance is None
        ):
            transport.forget_send(request_id)
            self._sends_failed += 1
            raise AdapterPermanentError(
                "backend stopped after the send was admitted; inspect the mesh before replay"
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
        feedback: DeferredHandoffCompleted | DeferredHandoffFailed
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
                    if send_result.state
                    in ("too_large", "invalid", "partial", "uncertain")
                    else "exhausted"
                ),
                error=f"send_result {send_result.state}",
            )
        self._schedule_feedback(sink, feedback, self._feedback_journal)

    def _schedule_feedback(
        self,
        sink: Callable[[DeliveryFeedback], Awaitable[str | None]],
        feedback: DeferredHandoffCompleted | DeferredHandoffFailed,
        journal: TerminalFeedbackJournal | None,
    ) -> asyncio.Future[Any]:
        if journal is None:
            task = asyncio.create_task(self._report_terminal_feedback(sink, feedback))
        else:
            journal.stage(feedback)
            task = asyncio.create_task(journal.flush(feedback))
        self._feedback_tasks.add(task)
        task.add_done_callback(self._feedback_tasks.discard)
        return task

    async def _report_terminal_feedback(
        self,
        sink: Callable[[DeliveryFeedback], Awaitable[str | None]],
        feedback: DeferredHandoffCompleted | DeferredHandoffFailed,
    ) -> str | None:
        try:
            result = await sink(feedback)
        except asyncio.CancelledError:
            self._deferred_feedback_unconfirmed += 1
            raise
        except Exception as exc:
            _logger.warning(
                "delivery feedback sink failed to acknowledge finalization (%s)",
                type(exc).__name__,
            )
            self._deferred_feedback_unconfirmed += 1
            return "unconfirmed"
        if result == "committed":
            self._deferred_finalized += 1
        elif result == "rejected":
            self._deferred_feedback_rejected += 1
        else:
            self._deferred_feedback_unconfirmed += 1
        return result

    def _fail_abandoned_deferred_sends(self) -> None:
        """Finalize deferred work whose backend can no longer report a result."""
        sink = (
            getattr(self.ctx, "report_delivery_feedback", None)
            if self.ctx is not None
            else None
        )
        while self._deferred_by_request:
            _, provenance = self._deferred_by_request.popitem()
            self._sends_failed += 1
            if sink is not None:
                self._schedule_feedback(
                    sink,
                    DeferredHandoffFailed(
                        attempt_provenance=provenance,
                        outcome="abandoned",
                        error="backend ended with the send still in flight",
                    ),
                    self._feedback_journal,
                )

    # -- Inbound simulation (tests and smoke) --------------------------------

    async def simulate_inbound(self, event: MessageEvent) -> None:
        """Await one simulated message through normal bounded ingress."""
        if self.ctx is None:
            raise RuntimeError(
                f"Adapter {self.adapter_id!r} has not been started; "
                "call start() before simulate_inbound()."
            )
        task = self._schedule_message(event)
        if task is not None:
            await task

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
            "authorship_failures_ignored": self._authorship_failures_ignored,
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
            "deferred_feedback_rejected": self._deferred_feedback_rejected,
            "deferred_feedback_unconfirmed": self._deferred_feedback_unconfirmed,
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
            base["radio_links"] = radio_state.links
            base["radio_neighbors"] = radio_state.neighbors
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
