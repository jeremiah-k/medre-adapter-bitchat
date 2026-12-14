"""Adapter behavior against the bundled fake backend subprocess.

Lifecycle and honest readiness run against a backend the adapter spawns
itself. Ingress classification, dedup, and echo suppression run through
``simulate_inbound`` (the family's deterministic admission path), which
drives the same gates as the live callback. The full send_result mapping
is exercised end to end: sent_local → completed local handoff, no_link →
honest failure, too_large/invalid → permanent, and budget expiry with
only queued admission → the deferred contract with attempt provenance
and later feedback.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
from dataclasses import replace
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, Mock

import pytest
from medre.core.contracts.adapter import (
    AdapterPermanentError,
    AdapterSendError,
)
from medre.core.events.delivery import DeliveryAttemptProvenance
from medre.core.rendering.renderer import RenderingResult
from medre.core.storage.sqlite.storage import SQLiteStorage
from medre_bitchat_tests.helpers.async_utils import wait_until
from medre_bitchat_tests.helpers.backend_process import (
    backend_argv,
    make_message_payload,
)
from medre_bitchat_tests.helpers.running_adapter import running_adapter

from medre.adapters.bitchat.adapter import BitchatAdapter
from medre.adapters.bitchat.errors import BitchatConnectionError, BitchatProtocolError
from medre.adapters.bitchat.packet_classifier import BitchatMessageGate
from medre.adapters.bitchat.protocol import (
    MessageEvent,
    RadioState,
    SendResult,
    parse_line,
)
from medre.adapters.bitchat.transport import SendCancelled
from medre.config.adapters.bitchat import BitchatConfig

FAKE_PEER_ID = "aa" * 8
REMOTE_PEER_ID = "bb" * 8


def _stable_key(peer_id: str, timestamp_ms: int, text: str) -> str:
    digest = hashlib.sha256(text.encode("utf-8")).hexdigest()
    return f"bitchat.pub.v1:{peer_id}:{timestamp_ms}:{digest}"


def make_message_event(
    text: str = "hello mesh",
    peer_id: str = REMOTE_PEER_ID,
    timestamp_ms: int = 1700000000000,
    provenance: str = "live",
    verified: bool | None = True,
    display_name: str | None = "remote-peer",
    key: str | None = None,
) -> MessageEvent:
    return MessageEvent(
        key=key or _stable_key(peer_id, timestamp_ms, text),
        peer_id=peer_id,
        display_name=display_name,
        timestamp_ms=timestamp_ms,
        text=text,
        provenance=provenance,
        verified=verified,
        ingress="in:AA",
        hops_left=7,
    )


def make_render(text: str, adapter_id: str = "b1") -> RenderingResult:
    return RenderingResult(
        event_id="evt-1",
        target_adapter=adapter_id,
        target_channel="#mesh",
        payload={"text": text, "channel": "#mesh"},
        attempt_provenance=DeliveryAttemptProvenance(
            event_id="evt-1",
            delivery_plan_id="plan-1",
            outbox_id="outbox-1",
            attempt_number=1,
            target_adapter=adapter_id,
            target_channel="#mesh",
            source="live",
        ),
    )


def wire_message_record(**kwargs: Any) -> str:
    """One ``message`` wire record, as a backend would print it."""
    record = dict(make_message_payload(**kwargs))
    record["type"] = "message"
    record["v"] = 1
    record["hops_left"] = 7
    return json.dumps(record)


class TestLifecycle:
    async def test_start_binds_own_peer_id_and_reports_health(
        self, make_adapter_context
    ):
        async with running_adapter(make_adapter_context) as adapter:
            info = await adapter.health_check()
            assert info.health == "healthy"
            assert info.platform == "bitchat"
            assert info.role.value == "transport"
            rows = adapter.startup_info()["rows"]
            assert rows[0][0]["name"] == "peer_id"
            assert rows[0][0]["value"] == FAKE_PEER_ID

    async def test_unready_radio_reports_degraded_not_failed(
        self, make_adapter_context
    ):
        async with running_adapter(
            make_adapter_context, backend={"radio_unready": "controller busy"}
        ) as adapter:
            info = await adapter.health_check()
            assert info.health == "degraded"
            diagnostics = adapter.diagnostics()
            assert diagnostics["radio_ready"] is False
            assert diagnostics["radio_reason"] == "controller busy"

    async def test_missing_backend_fails_with_actionable_error(
        self, make_adapter_context, monkeypatch
    ):
        config = BitchatConfig(
            adapter_id="b1",
            connection_type="subprocess",
            backend_command=["/nonexistent/witchat/path", "--headless-mesh"],
        )
        adapter = BitchatAdapter(config)
        with pytest.raises(BitchatConnectionError) as excinfo:
            await adapter.start(make_adapter_context("b1"))
        assert "docs/BACKEND.md" in str(excinfo.value)
        await adapter.stop(timeout=5.0)

    async def test_stop_is_idempotent(self, make_adapter_context):
        async with running_adapter(make_adapter_context) as adapter:
            pass
        await adapter.stop(timeout=5.0)

    async def test_restart_after_stop(self, make_adapter_context):
        config = BitchatConfig(
            adapter_id="b1",
            connection_type="subprocess",
            backend_command=backend_argv(),
        )
        adapter = BitchatAdapter(config)
        await adapter.start(make_adapter_context("b1"))
        await adapter.stop(timeout=5.0)
        await adapter.start(make_adapter_context("b1"))
        try:
            assert (await adapter.health_check()).health == "healthy"
        finally:
            await adapter.stop(timeout=5.0)

    async def test_start_is_idempotent_when_started(self, make_adapter_context):
        config = BitchatConfig(
            adapter_id="b1",
            connection_type="subprocess",
            backend_command=backend_argv(),
        )
        adapter = BitchatAdapter(config)
        await adapter.start(make_adapter_context("b1"))
        try:
            transport_before = adapter._transport
            # A start on an already-started adapter is a no-op (family
            # lifecycle rule): no second backend, no state reset.
            await adapter.start(make_adapter_context("b1"))
            assert adapter._transport is transport_before
            assert (await adapter.health_check()).health == "healthy"
        finally:
            await adapter.stop(timeout=5.0)


class TestIngressViaSimulate:
    async def test_live_message_published_with_stable_key_native_ref(
        self, make_adapter_context, inbound_collector
    ):
        async with running_adapter(make_adapter_context) as adapter:
            await adapter.simulate_inbound(make_message_event(text="fresh live text"))
            assert len(inbound_collector.events) == 1
            event = inbound_collector.events[0]
            assert event.payload == {"body": "fresh live text"}
            assert event.source_channel_id == "#mesh"
            assert event.source_transport_id == REMOTE_PEER_ID
            assert event.source_native_ref is not None
            assert event.source_native_ref.native_message_id == _stable_key(
                REMOTE_PEER_ID, 1700000000000, "fresh live text"
            )

    async def test_native_repeat_does_not_publish_twice(
        self, make_adapter_context, inbound_collector
    ):
        # Same stable key delivered twice by the mesh (relay repeat): the
        # second delivery is suppressed, so no second inbound event — and
        # therefore no second outbound route — can exist.
        async with running_adapter(make_adapter_context) as adapter:
            event = make_message_event(text="repeated text")
            await adapter.simulate_inbound(event)
            await adapter.simulate_inbound(event)
            assert len(inbound_collector.events) == 1
            assert adapter.diagnostics()["dedup_suppressed"] == 1

    async def test_lru_pressure_keeps_in_flight_publication_reserved(
        self, make_adapter_context, monkeypatch
    ):
        monkeypatch.setattr("medre.adapters.bitchat.adapter._DEDUP_MAX_SIZE", 1)
        blocked = make_message_event(text="blocked")
        arrived = asyncio.Event()
        release = asyncio.Event()
        async with running_adapter(make_adapter_context) as adapter:

            async def publish(event):
                if event.payload["body"] == "blocked":
                    arrived.set()
                    await release.wait()

            assert adapter.ctx is not None
            adapter.ctx.publish_inbound = publish
            adapter._on_message(blocked)
            await asyncio.wait_for(arrived.wait(), timeout=1)
            await adapter.simulate_inbound(make_message_event(text="completed"))
            await adapter.simulate_inbound(make_message_event(text="evicts completed"))
            adapter._on_message(blocked)
            assert adapter.diagnostics()["dedup_suppressed"] == 1
            assert adapter.diagnostics()["pending_ingress_callbacks"] == 1
            release.set()
            assert await wait_until(
                lambda: adapter.diagnostics()["inbound_published"] == 3
            )

    async def test_own_echo_suppressed(self, make_adapter_context, inbound_collector):
        async with running_adapter(make_adapter_context) as adapter:
            await adapter.simulate_inbound(
                make_message_event(text="own echo", peer_id=FAKE_PEER_ID)
            )
            assert inbound_collector.events == []
            diagnostics = adapter.diagnostics()
            assert diagnostics["own_echoes_suppressed"] == 1
            assert diagnostics["messages_relayed"] == 0

    async def test_gossip_not_forwarded_by_default(
        self, make_adapter_context, inbound_collector
    ):
        async with running_adapter(make_adapter_context) as adapter:
            await adapter.simulate_inbound(
                make_message_event(text="replayed history", provenance="gossip")
            )
            assert inbound_collector.events == []
            assert adapter.diagnostics()["messages_gossip_ignored"] == 1

    async def test_distinct_same_sender_same_time_messages_both_relay(
        self, make_adapter_context, inbound_collector
    ):
        # Same sender and timestamp but different bodies: the stable key's
        # body digest separates them; neither is deduped away.
        async with running_adapter(make_adapter_context) as adapter:
            await adapter.simulate_inbound(
                make_message_event(text="one", timestamp_ms=1700000000000)
            )
            await adapter.simulate_inbound(
                make_message_event(text="two", timestamp_ms=1700000000000)
            )
            assert len(inbound_collector.events) == 2

    async def test_malformed_key_is_ignored_not_published(
        self, make_adapter_context, inbound_collector
    ):
        async with running_adapter(make_adapter_context) as adapter:
            await adapter.simulate_inbound(
                make_message_event(text="bad key", key="not-a-native-key")
            )
            assert inbound_collector.events == []
            assert adapter.diagnostics()["malformed_key_ignored"] == 1

    def test_authorship_evidence_separates_text_gate_decisions(self):
        # Three parsed text records that differ only in the backend's
        # authorship evidence: checked and passed relays, checked and failed
        # is refused under its own reason, and no peer key to check against
        # keeps the live-text rule.
        decisions = {}
        for verified, label in ((True, "passed"), (False, "failed"), (None, "absent")):
            parsed = parse_line(
                wire_message_record(text="gate evidence", verified=verified)
            )
            assert isinstance(parsed, MessageEvent)
            decisions[label] = BitchatMessageGate().classify(parsed)
        assert decisions["passed"].action == "relay"
        assert decisions["failed"].action == "ignore"
        assert decisions["failed"].reason == "authorship_failed"
        assert decisions["absent"].action == "relay"

    async def test_failed_authorship_text_ignored_before_dedup(
        self, make_adapter_context, inbound_collector
    ):
        # A text event whose authorship check explicitly failed is refused
        # before the dedup key is reserved, so the same native key delivered
        # again with a passed check is still admitted.
        async with running_adapter(make_adapter_context) as adapter:
            failed = parse_line(
                wire_message_record(text="failed check", verified=False)
            )
            assert isinstance(failed, MessageEvent)
            await adapter.simulate_inbound(failed)
            assert inbound_collector.events == []
            diagnostics = adapter.diagnostics()
            assert diagnostics["authorship_failures_ignored"] == 1
            assert diagnostics["messages_relayed"] == 0
            assert diagnostics["dedup_suppressed"] == 0

            verified = parse_line(
                wire_message_record(text="failed check", verified=True)
            )
            assert isinstance(verified, MessageEvent)
            await adapter.simulate_inbound(verified)
            assert len(inbound_collector.events) == 1
            assert adapter.diagnostics()["dedup_suppressed"] == 0

    async def test_unknown_authorship_text_still_relays(
        self, make_adapter_context, inbound_collector
    ):
        # The backend had no verified peer key for the sender: the text is
        # bridged and the attribution layer presents the backend's unknown
        # verification, unchanged.
        async with running_adapter(make_adapter_context) as adapter:
            event = parse_line(wire_message_record(text="no peer key", verified=None))
            assert isinstance(event, MessageEvent)
            assert event.verified is None
            await adapter.simulate_inbound(event)
            assert len(inbound_collector.events) == 1
            assert adapter.diagnostics()["authorship_failures_ignored"] == 0

    def test_non_boolean_verified_record_never_reaches_the_gate(self):
        # A present verified value of another JSON type violates the record
        # contract. The parser refuses the whole record the way it refuses a
        # wrong-typed timestamp, so no gate decision can relay it with
        # unknown attribution; the transport counts the refused line as a
        # protocol error and keeps running.
        with pytest.raises(BitchatProtocolError):
            parse_line(wire_message_record(text="string evidence", verified="false"))


class TestSendMapping:
    async def test_sent_local_is_completed_local_handoff(self, make_adapter_context):
        async with running_adapter(make_adapter_context) as adapter:
            result = await adapter.deliver(make_render("outbound text"))
            assert result.disposition == "transport_handoff"
            assert result.confirmation_level == "local_transport"
            assert result.native_message_id is not None
            assert result.native_message_id.startswith("bitchat.pub.v1:")
            assert result.native_channel_id == "#mesh"
            assert "fake-link-1" in result.note
            assert result.metadata["bitchat"]["send_state"] == "sent_local"

    @pytest.mark.parametrize("observed_terminal", [True, False])
    async def test_cancelled_submission_reports_exact_attempt_feedback(
        self, make_adapter_context, feedback_collector, monkeypatch, observed_terminal
    ):
        async with running_adapter(make_adapter_context) as adapter:
            request_id = "send-cancelled"
            native_key = _stable_key(FAKE_PEER_ID, 1700000000000, "outbound text")
            terminal = (
                SendResult(
                    request_id, "sent_local", native_key, ("link",), (("link",),)
                )
                if observed_terminal
                else None
            )
            transport = adapter._transport
            monkeypatch.setattr(
                transport, "send_public", AsyncMock(return_value=request_id)
            )
            monkeypatch.setattr(
                transport, "wait_send", AsyncMock(side_effect=SendCancelled(terminal))
            )
            render = make_render("outbound text")
            with pytest.raises(asyncio.CancelledError):
                await adapter.deliver(render)

            (feedback,) = feedback_collector.feedback
            assert feedback.attempt_provenance is render.attempt_provenance
            if observed_terminal:
                assert feedback.handoff.native_message_id == native_key
                assert feedback.handoff.confirmation_level == "local_transport"
            else:
                assert feedback.outcome == "permanent_failed"
                assert "inspect before replay" in feedback.error

    @pytest.mark.parametrize(
        "state", ["no_link", "no_radio", "overflow", "partial", "uncertain"]
    )
    async def test_transport_failure_states_classify_replay_safety(
        self, make_adapter_context, state
    ):
        async with running_adapter(
            make_adapter_context,
            backend={"send_state": state},
            send_result_timeout_seconds=5.0,
        ) as adapter:
            with pytest.raises(AdapterSendError) as excinfo:
                await adapter.deliver(make_render("hello"))
            assert excinfo.value.transient is (
                state in {"no_link", "no_radio", "overflow"}
            )
            assert state in str(excinfo.value)
            assert adapter.diagnostics()["send_failure_states"][state] == 1

    async def test_too_large_is_permanent(self, make_adapter_context):
        async with running_adapter(
            make_adapter_context,
            backend={"send_state": "too_large"},
            send_result_timeout_seconds=5.0,
        ) as adapter:
            with pytest.raises(AdapterPermanentError):
                await adapter.deliver(make_render("hello"))

    async def test_invalid_is_permanent(self, make_adapter_context):
        async with running_adapter(
            make_adapter_context,
            backend={"send_state": "invalid"},
            send_result_timeout_seconds=5.0,
        ) as adapter:
            with pytest.raises(AdapterPermanentError):
                await adapter.deliver(make_render("hello"))

    @pytest.mark.parametrize(
        ("acknowledgement", "counts"),
        [
            ("committed", (1, 0, 0)),
            ("rejected", (0, 1, 0)),
            ("unconfirmed", (0, 0, 1)),
            (None, (0, 0, 1)),
        ],
    )
    async def test_queued_only_budget_expiry_defers_with_provenance(
        self, make_adapter_context, feedback_collector, acknowledgement, counts
    ):
        # 400 ms delay exceeds the 0.2 s budget: only `queued` admission
        # is proven when deliver must return.
        feedback_collector.result = acknowledgement
        async with running_adapter(
            make_adapter_context,
            backend={"send_delay_ms": 400},
            send_result_timeout_seconds=0.2,
        ) as adapter:
            provenance = DeliveryAttemptProvenance(
                event_id="evt-1",
                delivery_plan_id="plan-1",
                outbox_id="outbox-1",
                attempt_number=1,
                target_adapter=adapter.adapter_id,
                target_channel="#mesh",
                source="live",
            )
            render = RenderingResult(
                event_id="evt-1",
                target_adapter=adapter.adapter_id,
                target_channel="#mesh",
                payload={"text": "slow hello", "channel": "#mesh"},
                attempt_provenance=provenance,
                outbox_id="outbox-1",
                attempt_number=1,
            )
            result = await adapter.deliver(render)
            assert result.disposition == "deferred"
            assert result.confirmation_level == "local_queue"
            assert result.native_message_id is None
            assert adapter.diagnostics()["sends_deferred"] == 1
            # The terminal result arrives later and is reported through
            # the feedback sink as a completed transport handoff.
            await wait_until(
                lambda: any(
                    getattr(f, "kind", None) == "deferred_handoff_completed"
                    for f in feedback_collector.feedback
                ),
                timeout=3.0,
            )
            feedback = feedback_collector.feedback[-1]
            assert feedback.attempt_provenance is provenance
            assert feedback.handoff.disposition == "transport_handoff"
            assert feedback.handoff.native_message_id.startswith("bitchat.pub.v1:")
            diagnostics = adapter.diagnostics()
            assert (
                diagnostics["sends_deferred_finalized"],
                diagnostics["deferred_feedback_rejected"],
                diagnostics["deferred_feedback_unconfirmed"],
            ) == counts

    async def test_checkpoint_replays_terminal_fact_without_a_second_native_send(
        self, tmp_path, make_adapter_context, feedback_collector
    ):
        storage = SQLiteStorage(db_path=str(tmp_path / "state.sqlite"))
        await storage.initialize()

        def context(adapter_id):
            ctx = make_adapter_context(adapter_id)

            async def load(stream):
                return await storage.get_adapter_checkpoint(adapter_id, stream)

            async def commit(stream, cursor, metadata):
                await storage.put_adapter_checkpoint(
                    adapter_id, stream, cursor, metadata_json=metadata
                )

            ctx.load_checkpoint = load
            ctx.commit_checkpoint = commit
            return ctx

        render = make_render("retained local handoff")
        try:
            feedback_collector.result = "unconfirmed"
            async with running_adapter(
                context,
                backend={"send_delay_ms": 400},
                send_result_timeout_seconds=0.2,
            ) as adapter:
                handoff = await adapter.deliver(render)
                assert handoff.disposition == "deferred"
                await wait_until(lambda: len(feedback_collector.feedback) == 1)
                (original,) = feedback_collector.feedback
                assert original.handoff.confirmation_level == "local_transport"
                with pytest.raises(AdapterSendError, match="unresolved terminal"):
                    await adapter.deliver(render)
                assert adapter.diagnostics()["sends_submitted"] == 1

            feedback_collector.result = "committed"
            async with running_adapter(context) as restarted:
                assert feedback_collector.feedback == [original, original]
                assert restarted.diagnostics()["sends_submitted"] == 0
                assert restarted.diagnostics()["sends_deferred_finalized"] == 1

            async with running_adapter(context) as restarted:
                assert len(feedback_collector.feedback) == 2
                assert restarted.diagnostics()["sends_submitted"] == 0
        finally:
            await storage.close()

    async def test_deferred_budget_expiry_reports_late_failure(
        self, make_adapter_context, feedback_collector
    ):
        async with running_adapter(
            make_adapter_context,
            backend={"send_state": "no_link", "send_delay_ms": 400},
            send_result_timeout_seconds=0.2,
        ) as adapter:
            provenance = DeliveryAttemptProvenance(
                event_id="evt-2",
                delivery_plan_id="plan-2",
                outbox_id="outbox-2",
                attempt_number=1,
                target_adapter=adapter.adapter_id,
                target_channel="#mesh",
                source="live",
            )
            render = RenderingResult(
                event_id="evt-2",
                target_adapter=adapter.adapter_id,
                target_channel="#mesh",
                payload={"text": "hello", "channel": "#mesh"},
                attempt_provenance=provenance,
                outbox_id="outbox-2",
                attempt_number=1,
            )
            result = await adapter.deliver(render)
            assert result.disposition == "deferred"
            await wait_until(
                lambda: any(
                    getattr(f, "kind", None) == "deferred_handoff_failed"
                    for f in feedback_collector.feedback
                ),
                timeout=3.0,
            )
            feedback = feedback_collector.feedback[-1]
            assert feedback.outcome == "exhausted"
            assert feedback.error == "send_result no_link"

    async def test_backend_exit_finalizes_deferred_send_and_updates_health(
        self, make_adapter_context, feedback_collector
    ):
        async with running_adapter(
            make_adapter_context,
            backend={"send_delay_ms": 5000},
            send_result_timeout_seconds=0.2,
        ) as adapter:
            provenance = DeliveryAttemptProvenance(
                event_id="evt-1",
                delivery_plan_id="plan-1",
                outbox_id="outbox-1",
                attempt_number=1,
                target_adapter=adapter.adapter_id,
                target_channel="#mesh",
                source="live",
            )
            render = RenderingResult(
                event_id="evt-1",
                target_adapter=adapter.adapter_id,
                target_channel="#mesh",
                payload={"text": "hello", "channel": "#mesh"},
                attempt_provenance=provenance,
            )
            assert (await adapter.deliver(render)).disposition == "deferred"
            transport = adapter._transport
            assert transport is not None and transport._process is not None
            transport._process.kill()

            assert await wait_until(lambda: len(feedback_collector.feedback) == 1)
            feedback = feedback_collector.feedback[0]
            assert feedback.attempt_provenance is provenance
            assert feedback.outcome == "abandoned"
            assert adapter.diagnostics()["health"] == "degraded"
            assert not adapter.diagnostics()["radio_ready"]

    async def test_send_deadline_bounds_a_stalled_command_pipe(
        self, make_adapter_context, monkeypatch
    ):
        async with running_adapter(
            make_adapter_context, send_result_timeout_seconds=0.01
        ) as adapter:
            transport = adapter._transport
            assert transport is not None and transport._process is not None
            stdin = transport._process.stdin
            assert stdin is not None

            async def stall():
                await asyncio.Future()

            writes = []
            with monkeypatch.context() as patch:
                patch.setattr(stdin, "drain", stall)
                patch.setattr(stdin, "write", writes.append)
                async with asyncio.timeout(1):
                    with pytest.raises(
                        AdapterSendError, match="not submitted before the send deadline"
                    ):
                        await adapter.deliver(make_render("hello"))
            assert not transport._pending
            assert writes == []

    @pytest.mark.parametrize("missing", ["attempt", "feedback"])
    async def test_missing_deferred_prerequisite_prevents_submission(
        self, make_adapter_context, monkeypatch, missing
    ):
        async with running_adapter(make_adapter_context) as adapter:
            transport = adapter._transport
            assert transport is not None
            from unittest.mock import AsyncMock

            send = AsyncMock()
            monkeypatch.setattr(transport, "send_public", send)
            render = make_render("hello")
            if missing == "attempt":
                object.__setattr__(render, "attempt_provenance", None)
            else:
                object.__setattr__(adapter.ctx, "report_delivery_feedback", None)
            with pytest.raises(AdapterPermanentError, match="attempt provenance"):
                await adapter.deliver(render)
            send.assert_not_called()

    async def test_queued_wait_cannot_register_deferral_after_stop_begins(
        self, make_adapter_context, monkeypatch
    ):
        from unittest.mock import AsyncMock

        async with running_adapter(make_adapter_context) as adapter:
            transport = adapter._transport
            assert transport is not None
            forget = Mock()

            with monkeypatch.context() as patch:

                async def expire_during_stop(request_id, timeout):
                    patch.setattr(adapter, "_started", False)
                    raise TimeoutError

                patch.setattr(
                    transport, "send_public", AsyncMock(return_value="admitted")
                )
                patch.setattr(transport, "wait_send", expire_during_stop)
                patch.setattr(transport, "forget_send", forget)
                with pytest.raises(
                    AdapterPermanentError, match="stopped after the send was admitted"
                ):
                    await adapter.deliver(make_render("hello"))
            forget.assert_called_once_with("admitted")
            assert not adapter._deferred_by_request

    async def test_deliver_refuses_non_rendering_result(self, make_adapter_context):
        async with running_adapter(make_adapter_context) as adapter:
            with pytest.raises(AdapterPermanentError):
                await adapter.deliver({"text": "raw dict"})  # type: ignore[arg-type]

    async def test_deliver_refuses_foreign_channel(self, make_adapter_context):
        async with running_adapter(make_adapter_context) as adapter:
            with pytest.raises(AdapterPermanentError):
                await adapter.deliver(
                    RenderingResult(
                        event_id="evt-1",
                        target_adapter=adapter.adapter_id,
                        target_channel="#other",
                        payload={"text": "hello", "channel": "#other"},
                    )
                )

    async def test_deliver_refuses_mismatched_envelope_channel(
        self, make_adapter_context
    ):
        async with running_adapter(make_adapter_context) as adapter:
            with pytest.raises(AdapterPermanentError, match="rendered channel"):
                await adapter.deliver(
                    RenderingResult(
                        event_id="evt-1",
                        target_adapter=adapter.adapter_id,
                        target_channel="#other",
                        payload={"text": "hello", "channel": adapter._config.channel},
                    )
                )

    async def test_deliver_refuses_radio_plans(self, make_adapter_context):
        async with running_adapter(make_adapter_context) as adapter:
            render = make_render("hello")
            object.__setattr__(render, "radio_plan", object())
            with pytest.raises(AdapterPermanentError):
                await adapter.deliver(render)

    async def test_sent_send_echoes_suppressed_end_to_end(
        self, make_adapter_context, inbound_collector
    ):
        # With --echo-sends the fake echoes every sent_local send back as
        # a message from the node's own peer id: the adapter must not
        # relay its own send back into the pipeline.
        async with running_adapter(
            make_adapter_context, backend={"echo_sends": True}
        ) as adapter:
            result = await adapter.deliver(make_render("hello mesh"))
            assert result.disposition == "transport_handoff"
            await wait_until(
                lambda: adapter.diagnostics()["own_echoes_suppressed"] == 1,
                timeout=3.0,
            )
            assert inbound_collector.events == []

    async def test_core_bound_delivery_validates_target_binding(
        self, make_adapter_context
    ):
        async with running_adapter(make_adapter_context) as adapter:
            provenance = DeliveryAttemptProvenance(
                event_id="evt-9",
                delivery_plan_id="plan-9",
                outbox_id="outbox-9",
                attempt_number=1,
                target_adapter=adapter.adapter_id,
                target_channel="#mesh",
                source="live",
            )
            render = RenderingResult(
                event_id="evt-9",
                target_adapter=adapter.adapter_id,
                target_channel="#mesh",
                payload={"text": "hello", "channel": "#mesh"},
                attempt_provenance=provenance,
            )
            # Simulate a result whose envelope was tampered with after
            # core froze it (prebuilt results bypassing the renderer):
            # mutate the provenance the frozen result already carries.
            object.__setattr__(provenance, "target_adapter", "other-node")
            with pytest.raises(AdapterPermanentError):
                await adapter.deliver(render)

    async def test_core_bound_delivery_accepts_matching_provenance(
        self, make_adapter_context
    ):
        async with running_adapter(make_adapter_context) as adapter:
            provenance = DeliveryAttemptProvenance(
                event_id="evt-9",
                delivery_plan_id="plan-9",
                outbox_id="outbox-9",
                attempt_number=1,
                target_adapter=adapter.adapter_id,
                target_channel="#mesh",
                source="live",
            )
            render = RenderingResult(
                event_id="evt-9",
                target_adapter=adapter.adapter_id,
                target_channel="#mesh",
                payload={"text": "hello", "channel": "#mesh"},
                attempt_provenance=provenance,
            )
            result = await adapter.deliver(render)
            assert result.disposition == "transport_handoff"

    async def test_before_native_send_grant_runs_after_pipe_drain(
        self, make_adapter_context, monkeypatch
    ):
        grants: list[int] = []
        drained = asyncio.Event()

        async def grant() -> None:
            assert drained.is_set()
            grants.append(1)

        async with running_adapter(make_adapter_context) as adapter:
            transport = adapter._transport
            assert transport is not None
            stdin = transport._running_stdin()
            drain = stdin.drain

            async def observe_drain():
                await drain()
                drained.set()

            monkeypatch.setattr(stdin, "drain", observe_drain)
            render = RenderingResult(
                event_id="evt-1",
                target_adapter=adapter.adapter_id,
                target_channel="#mesh",
                payload={"text": "hello", "channel": "#mesh"},
                before_native_send=grant,
                attempt_provenance=make_render("hello").attempt_provenance,
            )
            result = await adapter.deliver(render)
            assert result.disposition == "transport_handoff"
            assert grants == [1]

    async def test_stop_requested_during_grant_refuses_native_submission(
        self, make_adapter_context, monkeypatch
    ):
        entered = asyncio.Event()
        release = asyncio.Event()
        async with running_adapter(make_adapter_context) as adapter:
            transport = adapter._transport
            assert transport is not None
            stdin = transport._running_stdin()
            write = Mock(wraps=stdin.write)
            monkeypatch.setattr(stdin, "write", write)
            original_stop = adapter._stop_backend

            async def paused_stop(timeout):
                entered.set()
                await release.wait()
                await original_stop(timeout)

            monkeypatch.setattr(adapter, "_stop_backend", paused_stop)
            stop_task = None

            async def grant():
                nonlocal stop_task
                stop_task = asyncio.create_task(adapter.stop())
                await entered.wait()
                assert not transport.running

            try:
                render = replace(make_render("hello"), before_native_send=grant)
                with pytest.raises(AdapterSendError, match="backend is not running"):
                    await adapter.deliver(render)
                write.assert_not_called()
                assert not transport._pending
                assert adapter.diagnostics()["sends_submitted"] == 0
            finally:
                release.set()
                if stop_task is not None:
                    await stop_task


class TestSimulateLifecycle:
    async def test_simulate_inbound_publishes_and_dedups(
        self, make_adapter_context, inbound_collector
    ):
        async with running_adapter(make_adapter_context) as adapter:
            event = make_message_event(text="simulated")
            await adapter.simulate_inbound(event)
            await adapter.simulate_inbound(event)
            assert len(inbound_collector.events) == 1

    async def test_simulate_inbound_before_start_raises(self, make_adapter_context):
        config = BitchatConfig(
            adapter_id="b1",
            connection_type="subprocess",
            backend_command=backend_argv(),
        )
        adapter = BitchatAdapter(config)
        with pytest.raises(RuntimeError):
            await adapter.simulate_inbound(make_message_event())

    async def test_simulate_inbound_after_stop_is_refused(
        self, make_adapter_context, inbound_collector
    ):
        config = BitchatConfig(
            adapter_id="b1",
            connection_type="subprocess",
            backend_command=backend_argv(),
        )
        adapter = BitchatAdapter(config)
        await adapter.start(make_adapter_context("b1"))
        await adapter.stop(timeout=5.0)
        await adapter.simulate_inbound(make_message_event())
        assert inbound_collector.events == []


async def test_in_memory_fake_obeys_target_and_before_send_contract():
    from medre.adapters.fakes.bitchat import FakeBitchatAdapter

    adapter = FakeBitchatAdapter(adapter_id="b1")
    adapter.set_deliver_failure()
    with pytest.raises(AdapterSendError, match="simulated send failure"):
        await adapter.deliver(make_render("first"))

    async def deny():
        raise RuntimeError("denied before handoff")

    refused = RenderingResult(
        event_id="evt-1",
        target_adapter="b1",
        target_channel="#mesh",
        payload={"text": "second"},
        before_native_send=deny,
    )
    with pytest.raises(RuntimeError, match="denied before handoff"):
        await adapter.deliver(refused)
    with pytest.raises(AdapterPermanentError, match="target differs"):
        await adapter.deliver(make_render("foreign", adapter_id="another"))
    assert not adapter.delivered_payloads
    await adapter.deliver(make_render("accepted"))
    assert len(adapter.delivered_payloads) == 1


async def test_startup_preserves_a_message_in_the_handshake_burst(
    make_adapter_context, inbound_collector
):
    import sys

    child = """
import hashlib, json, sys, time
peer = 'bb' * 8
ts = time.time_ns() // 1_000_000
text = 'message in the handshake burst'
key = f'bitchat.pub.v1:{peer}:{ts}:{hashlib.sha256(text.encode()).hexdigest()}'
frames = [
    dict(v=1, type='hello', protocol=1, node=dict(peer_id='aa' * 8)),
    dict(v=1, type='radio_state', ready=True, links=2, neighbors=3),
    dict(v=1, type='message', key=key, peer_id=peer, timestamp_ms=ts,
         text=text, provenance='live'),
]
print(*map(json.dumps, frames), sep='\\n', flush=True)
sys.stdin.readline()
print(json.dumps(dict(v=1, type='goodbye', reason='requested', radio_released=True)))
"""
    config = BitchatConfig(
        adapter_id="b1",
        connection_type="subprocess",
        backend_command=[sys.executable, "-c", child],
    )
    adapter = BitchatAdapter(config)
    try:
        await adapter.start(make_adapter_context("b1"))
        assert await wait_until(lambda: len(inbound_collector.events) == 1)
        assert adapter.diagnostics()["radio_links"] == 2
        assert adapter.diagnostics()["radio_neighbors"] == 3
    finally:
        await adapter.stop()


# ---------------------------------------------------------------------------
# Periodic radio_state readiness logging (INFO on first/change, else DEBUG)
# ---------------------------------------------------------------------------


def _radio_state(ready: bool) -> RadioState:
    return RadioState(
        ready=ready,
        reason=None if ready else "radio controller down",
        advertising=None,
        advertising_error=None,
        links=2 if ready else 0,
        link_ids=(),
        neighbors=3 if ready else 0,
        stats={},
    )


def _logging_adapter(self, make_adapter_context):
    """A real started adapter over a stub transport with a refresh spy."""
    config = BitchatConfig(
        adapter_id="b1",
        connection_type="subprocess",
        backend_command=["/nonexistent/witchat/path", "--headless-mesh"],
    )
    adapter = BitchatAdapter(config)
    adapter._started = True
    adapter.ctx = make_adapter_context("b1")
    adapter._transport = SimpleNamespace(
        running=True,
        radio_state=None,
        owns_backend=False,
        hello=None,
    )
    refreshes: list[int] = []
    original = adapter._report_native_health

    def _spy(epoch: int) -> None:
        # Record only refreshes the real method would apply (its own guard
        # skips stale lifetimes and stopped adapters).
        if epoch == adapter._health_lifecycle_epoch and adapter._started:
            refreshes.append(epoch)
        original(epoch)

    adapter._report_native_health = _spy  # type: ignore[method-assign]
    return adapter, refreshes


def _report(self, adapter, epoch: int, ready: bool) -> None:
    adapter._transport.radio_state = _radio_state(ready)
    adapter._on_radio_state(epoch, _radio_state(ready))


class TestRadioStateReadinessLogging:
    def test_first_report_logs_info_and_refreshes_health(
        self, caplog, make_adapter_context
    ) -> None:
        adapter, refreshes = _logging_adapter(self, make_adapter_context)
        with caplog.at_level(logging.DEBUG, logger="test.b1"):
            _report(self, adapter, 0, ready=True)
        infos = [r for r in caplog.records if r.levelno == logging.INFO]
        assert len(infos) == 1
        assert "radio_state ready=True" in infos[0].getMessage()
        assert refreshes == [0]
        assert adapter._last_health == "healthy"

    def test_repeated_ready_true_degrades_to_debug_without_new_info(
        self, caplog, make_adapter_context
    ) -> None:
        adapter, refreshes = _logging_adapter(self, make_adapter_context)
        with caplog.at_level(logging.DEBUG, logger="test.b1"):
            _report(self, adapter, 0, ready=True)
            _report(self, adapter, 0, ready=True)
            _report(self, adapter, 0, ready=True)
        infos = [r for r in caplog.records if r.levelno == logging.INFO]
        debugs = [r for r in caplog.records if r.levelno == logging.DEBUG]
        assert len(infos) == 1
        assert len(debugs) == 2
        assert "(unchanged)" in debugs[-1].getMessage()
        assert refreshes == [0, 0, 0]
        assert adapter._last_health == "healthy"

    def test_every_readiness_transition_logs_info(
        self, caplog, make_adapter_context
    ) -> None:
        adapter, _refreshes = _logging_adapter(self, make_adapter_context)
        with caplog.at_level(logging.DEBUG, logger="test.b1"):
            _report(self, adapter, 0, ready=True)
            _report(self, adapter, 0, ready=False)
            _report(self, adapter, 0, ready=True)
        infos = [r for r in caplog.records if r.levelno == logging.INFO]
        assert [(m.getMessage().endswith("ready=True")) for m in infos] == [
            True,
            False,
            True,
        ]
        assert adapter._last_health == "healthy"

    def test_restart_resets_readiness_logging_per_lifecycle(
        self, caplog, make_adapter_context
    ) -> None:
        adapter, refreshes = _logging_adapter(self, make_adapter_context)
        with caplog.at_level(logging.DEBUG, logger="test.b1"):
            _report(self, adapter, 0, ready=True)
            # A real stop/start bumps the lifecycle epoch twice (stop, start);
            # the new lifetime's first report logs INFO again without any
            # explicit reset.
            adapter._health_lifecycle_epoch += 2
            _report(self, adapter, 2, ready=True)
        infos = [r for r in caplog.records if r.levelno == logging.INFO]
        assert len(infos) == 2
        assert refreshes == [0, 2]
        assert adapter._last_health == "healthy"

    def test_stale_epoch_report_is_silently_ignored(
        self, caplog, make_adapter_context
    ) -> None:
        adapter, refreshes = _logging_adapter(self, make_adapter_context)
        with caplog.at_level(logging.DEBUG, logger="test.b1"):
            _report(self, adapter, 0, ready=True)
            # A bumped lifecycle epoch makes the lifetime-0 callback stale.
            adapter._health_lifecycle_epoch += 1
            adapter._transport.radio_state = _radio_state(ready=False)
            adapter._on_radio_state(0, _radio_state(False))
        assert [r.levelno for r in caplog.records] == [logging.INFO]
        assert refreshes == [0]

    def test_shutdown_lifecycle_stops_radio_logging(
        self, caplog, make_adapter_context
    ) -> None:
        adapter, refreshes = _logging_adapter(self, make_adapter_context)
        with caplog.at_level(logging.DEBUG, logger="test.b1"):
            _report(self, adapter, 0, ready=True)
            # _stop_backend bumps the epoch and clears _started; the new
            # lifetime's callback must not log or refresh either.
            adapter._health_lifecycle_epoch += 1
            adapter._started = False
            caplog.clear()
            _report(self, adapter, 1, ready=True)
        assert caplog.records == []
        assert refreshes == [0]
