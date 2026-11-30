"""Route proofs per the design handoff.

One configured route in EACH direction against the bundled fake backend,
driven through the family's pipeline helpers (Route/Router/PipelineRunner):

- source adapter → bitchat context: an inbound event from a source
  adapter renders through the bitchat renderer and completes a local BLE
  handoff on the backend.
- bitchat → other context: a live backend message publishes inbound and
  the route renders and delivers it to the other adapter's context.
- dedup proof: a native repeat (the same stable key delivered twice) does
  not create a second outbound route.
- echo-suppression proof: the node's own echo never becomes an outbound
  delivery.
- gossip proof: gossip-provenance history stays out of live forwarding by
  default.

The source and sink adapters in this module are test-owned in-memory
adapters (no cross-adapter imports).
"""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pytest
from medre.core.contracts.adapter import (
    AdapterContext,
    AdapterContract,
    AdapterHandoffResult,
    AdapterInfo,
    AdapterRole,
)
from medre.core.engine.pipeline import PipelineConfig, PipelineRunner
from medre.core.events.bus import EventBus
from medre.core.events.canonical import CanonicalEvent
from medre.core.events.kinds import EventKind
from medre.core.events.metadata import EventMetadata
from medre.core.planning.fallback_resolution import FallbackResolver
from medre.core.planning.relation_resolution import RelationResolver
from medre.core.rendering.renderer import RenderingPipeline, RenderingResult
from medre.core.rendering.text import TextRenderer
from medre.core.routing import Route, Router, RouteSource, RouteTarget
from medre.core.storage.sqlite.storage import SQLiteStorage
from medre_bitchat_tests.helpers.async_utils import wait_until
from medre_bitchat_tests.helpers.backend_process import backend_argv

from medre.adapters.bitchat.adapter import BitchatAdapter
from medre.adapters.bitchat.protocol import MessageEvent
from medre.adapters.bitchat.renderer import BitchatRenderer
from medre.config.adapters.bitchat import BitchatConfig

FAKE_PEER_ID = "aa" * 8
REMOTE_PEER_ID = "bb" * 8
BITCHAT_NODE_ID = "bitchat-route-node"
SOURCE_ADAPTER_ID = "test-source"
SINK_ADAPTER_ID = "test-sink"


class InMemorySourceAdapter(AdapterContract):
    """Test-owned source adapter that publishes prebuilt canonical events."""

    adapter_id: str
    platform: str = "test-source"
    role: AdapterRole = AdapterRole.PRESENTATION

    def __init__(self, adapter_id: str) -> None:
        super().__init__()
        self.adapter_id = adapter_id
        self.ctx: AdapterContext | None = None

    async def start(self, ctx: AdapterContext) -> None:
        self.ctx = ctx
        self._mark_started(ctx)

    async def stop(self, timeout: float = 5.0) -> None:
        pass

    async def health_check(self) -> AdapterInfo:
        return AdapterInfo(
            adapter_id=self.adapter_id,
            platform=self.platform,
            role=self.role,
            version="test",
            health="healthy" if self.ctx is not None else "unknown",
        )

    async def deliver(self, result: RenderingResult) -> AdapterHandoffResult:
        raise AssertionError("the source adapter must not receive deliveries")

    async def publish(self, event: CanonicalEvent) -> None:
        await self.publish_inbound(event)

    def make_body_event(self, body: str, channel: str = "#general") -> CanonicalEvent:
        return CanonicalEvent(
            event_id=f"src-{body.replace(' ', '-')}",
            event_kind=EventKind.MESSAGE_CREATED,
            schema_version=1,
            timestamp=datetime.now(timezone.utc),
            source_adapter=self.adapter_id,
            source_transport_id="remote-user",
            source_channel_id=channel,
            parent_event_id=None,
            lineage=(),
            relations=(),
            payload={"body": body},
            metadata=EventMetadata(),
        )


class InMemorySinkAdapter(AdapterContract):
    """Test-owned sink adapter that records every rendered delivery."""

    adapter_id: str
    platform: str = "test-sink"
    role: AdapterRole = AdapterRole.PRESENTATION

    def __init__(self, adapter_id: str) -> None:
        super().__init__()
        self.adapter_id = adapter_id
        self.ctx: AdapterContext | None = None
        self.delivered: list[RenderingResult] = []

    async def start(self, ctx: AdapterContext) -> None:
        self.ctx = ctx
        self._mark_started(ctx)

    async def stop(self, timeout: float = 5.0) -> None:
        pass

    async def health_check(self) -> AdapterInfo:
        return AdapterInfo(
            adapter_id=self.adapter_id,
            platform=self.platform,
            role=self.role,
            version="test",
            health="healthy" if self.ctx is not None else "unknown",
        )

    async def deliver(self, result: RenderingResult) -> AdapterHandoffResult:
        self.delivered.append(result)
        return AdapterHandoffResult(
            confirmation_level="local_transport",
            note="test sink accepted the payload",
        )


class RouteWiring:
    """Pipeline wiring for one route proof against the fake backend."""

    def __init__(
        self, source: InMemorySourceAdapter, sink: InMemorySinkAdapter
    ) -> None:
        self.source = source
        self.sink = sink
        self.rendering_pipeline = RenderingPipeline()
        self.storage: SQLiteStorage | None = None
        self.runner: PipelineRunner | None = None
        self.bitchat: BitchatAdapter | None = None

    def register_bitchat_renderer(self, adapter_id: str) -> None:
        configs = {
            adapter_id: BitchatConfig(
                adapter_id=adapter_id,
                connection_type="subprocess",
                backend_command=backend_argv(),
            )
        }
        self.rendering_pipeline.register(BitchatRenderer(configs=configs), priority=50)
        self.rendering_pipeline.register_adapter_platform(adapter_id, "bitchat")
        self.rendering_pipeline.register(TextRenderer(), priority=100)

    def route_to_bitchat(self) -> Route:
        return Route(
            id="source-to-bitchat",
            source=RouteSource(
                adapter=SOURCE_ADAPTER_ID,
                event_kinds=("message.created",),
                channel="#general",
            ),
            targets=[RouteTarget(adapter=BITCHAT_NODE_ID, channel="#mesh")],
        )

    def route_to_sink(self) -> Route:
        return Route(
            id="bitchat-to-sink",
            source=RouteSource(
                adapter=BITCHAT_NODE_ID,
                event_kinds=("message.created",),
                channel="#mesh",
            ),
            targets=[RouteTarget(adapter=SINK_ADAPTER_ID, channel="#general")],
        )

    async def start(
        self,
        routes: list[Route],
        make_context: Any,
        db_path: Path,
        *,
        defer_send: bool = False,
    ) -> tuple[BitchatAdapter, InMemorySourceAdapter, InMemorySinkAdapter]:
        self.storage = SQLiteStorage(db_path=str(db_path))
        await self.storage.initialize()
        # The real bitchat adapter runs with a context whose
        # publish_inbound is the pipeline's ingress handler.
        self.bitchat = BitchatAdapter(
            BitchatConfig(
                adapter_id=BITCHAT_NODE_ID,
                connection_type="subprocess",
                backend_command=(
                    backend_argv(send_delay_ms=700) if defer_send else backend_argv()
                ),
                send_result_timeout_seconds=0.3 if defer_send else 5.0,
            )
        )
        self.runner = PipelineRunner(
            PipelineConfig(
                storage=self.storage,
                router=Router(routes=routes),
                fallback_resolver=FallbackResolver(),
                relation_resolver=RelationResolver(storage=self.storage),
                adapters={
                    SOURCE_ADAPTER_ID: self.source,
                    BITCHAT_NODE_ID: self.bitchat,
                    SINK_ADAPTER_ID: self.sink,
                },
                rendering_pipeline=self.rendering_pipeline,
                event_bus=EventBus(),
            )
        )
        await self.bitchat.start(self._context_for(BITCHAT_NODE_ID, make_context))
        await self.source.start(self._context_for(SOURCE_ADAPTER_ID, make_context))
        await self.sink.start(self._context_for(SINK_ADAPTER_ID, make_context))
        return self.bitchat, self.source, self.sink

    def _context_for(self, adapter_id: str, make_context: Any) -> AdapterContext:
        assert self.runner is not None
        ctx = make_context(adapter_id)
        ctx.publish_inbound = self.runner.handle_ingress
        ctx.report_delivery_feedback = self.runner._record_delivery_feedback
        return ctx

    async def teardown(self) -> None:
        if self.bitchat is not None:
            await self.bitchat.stop(timeout=5.0)
        if self.storage is not None:
            await self.storage.close()


def _mesh_message(text: str, peer_id: str, ts: int, digest: str) -> MessageEvent:
    return MessageEvent(
        key=f"bitchat.pub.v1:{peer_id}:{ts}:{digest}",
        peer_id=peer_id,
        display_name="remote-peer",
        timestamp_ms=ts,
        text=text,
        provenance="live",
        verified=True,
        ingress="in:AA",
        hops_left=7,
    )


@pytest.mark.parametrize("defer_send", [False, True])
async def test_source_to_bitchat_route_proof(
    make_adapter_context, tmp_path, defer_send
):
    """source → bitchat: one configured route completes a local BLE
    handoff against the fake backend."""
    source = InMemorySourceAdapter(SOURCE_ADAPTER_ID)
    sink = InMemorySinkAdapter(SINK_ADAPTER_ID)
    wiring = RouteWiring(source, sink)
    wiring.register_bitchat_renderer(BITCHAT_NODE_ID)
    try:
        adapter, _, _ = await wiring.start(
            [wiring.route_to_bitchat()],
            make_adapter_context,
            tmp_path / "routes.db",
            defer_send=defer_send,
        )
        event = source.make_body_event("hello from the source context")
        await source.publish(event)
        assert wiring.storage is not None

        async def stored_handoff():
            receipts = await wiring.storage.list_receipts_for_event(event.event_id)
            return [receipt for receipt in receipts if receipt.status == "sent"]

        assert await wait_until(stored_handoff, timeout=5.0)
        assert len(await stored_handoff()) == 1
        diagnostics = adapter.diagnostics()
        assert diagnostics["sends_submitted"] == 1
        assert diagnostics["sends_deferred"] == int(defer_send)
        assert diagnostics["sends_completed_local"] == 1
        assert diagnostics["sends_failed"] == 0
        assert diagnostics["messages_relayed"] == 0
    finally:
        await wiring.teardown()


async def test_bitchat_to_other_context_route_proof(make_adapter_context, tmp_path):
    """bitchat → other context: one live message crosses one configured
    route and reaches the other adapter's context."""
    source = InMemorySourceAdapter(SOURCE_ADAPTER_ID)
    sink = InMemorySinkAdapter(SINK_ADAPTER_ID)
    wiring = RouteWiring(source, sink)
    wiring.register_bitchat_renderer(BITCHAT_NODE_ID)
    try:
        adapter, _, _ = await wiring.start(
            [wiring.route_to_sink()], make_adapter_context, tmp_path / "routes.db"
        )
        await adapter.simulate_inbound(
            _mesh_message(
                "hello from the mesh", REMOTE_PEER_ID, 1700000000000, "ab" * 32
            )
        )
        assert await wait_until(lambda: len(sink.delivered) == 1, timeout=5.0)
        delivered = sink.delivered[0]
        # The sink is not a bitchat target, so the shared text renderer
        # renders the cross-context payload; the proof is that the mesh
        # text crossed the configured route into the other context.
        assert delivered.payload == {"text": "hello from the mesh"}
        assert delivered.target_adapter == SINK_ADAPTER_ID
        assert delivered.metadata["renderer"] == "text"
    finally:
        await wiring.teardown()


async def test_native_repeat_does_not_create_second_outbound_route(
    make_adapter_context, tmp_path
):
    """The dedup proof: one native repeat of the same stable key produces
    exactly one outbound delivery on the cross route."""
    source = InMemorySourceAdapter(SOURCE_ADAPTER_ID)
    sink = InMemorySinkAdapter(SINK_ADAPTER_ID)
    wiring = RouteWiring(source, sink)
    wiring.register_bitchat_renderer(BITCHAT_NODE_ID)
    try:
        adapter, _, _ = await wiring.start(
            [wiring.route_to_sink()], make_adapter_context, tmp_path / "routes.db"
        )
        repeat = _mesh_message("repeat me", REMOTE_PEER_ID, 1700000000000, "cd" * 32)
        await adapter.simulate_inbound(repeat)
        await adapter.simulate_inbound(repeat)
        await adapter.simulate_inbound(repeat)
        assert await wait_until(lambda: len(sink.delivered) == 1, timeout=5.0)
        assert len(sink.delivered) == 1
        assert adapter.diagnostics()["dedup_suppressed"] == 2
        # No delayed second delivery appears after the first settles.
        assert not await wait_until(lambda: len(sink.delivered) > 1, timeout=0.2)
    finally:
        await wiring.teardown()


async def test_own_echo_never_becomes_outbound_delivery(make_adapter_context, tmp_path):
    """The echo-suppression proof: the node's own echoed send never
    triggers an outbound delivery on the route, while genuine remote
    traffic on the same route still delivers."""
    source = InMemorySourceAdapter(SOURCE_ADAPTER_ID)
    sink = InMemorySinkAdapter(SINK_ADAPTER_ID)
    wiring = RouteWiring(source, sink)
    wiring.register_bitchat_renderer(BITCHAT_NODE_ID)
    try:
        adapter, _, _ = await wiring.start(
            [wiring.route_to_sink()], make_adapter_context, tmp_path / "routes.db"
        )
        await adapter.simulate_inbound(
            _mesh_message("my own echo", FAKE_PEER_ID, 1700000000000, "ef" * 32)
        )
        await wait_until(
            lambda: adapter.diagnostics()["own_echoes_suppressed"] == 1,
            timeout=3.0,
        )
        assert sink.delivered == []
        await adapter.simulate_inbound(
            _mesh_message("genuine traffic", REMOTE_PEER_ID, 1700000000001, "12" * 32)
        )
        assert await wait_until(lambda: len(sink.delivered) == 1, timeout=5.0)
        assert sink.delivered[0].payload["text"] == "genuine traffic"
    finally:
        await wiring.teardown()


async def test_gossip_history_stays_out_of_live_forwarding(
    make_adapter_context, tmp_path
):
    """Gossip-provenance messages are not forwarded by default."""
    source = InMemorySourceAdapter(SOURCE_ADAPTER_ID)
    sink = InMemorySinkAdapter(SINK_ADAPTER_ID)
    wiring = RouteWiring(source, sink)
    wiring.register_bitchat_renderer(BITCHAT_NODE_ID)
    try:
        adapter, _, _ = await wiring.start(
            [wiring.route_to_sink()], make_adapter_context, tmp_path / "routes.db"
        )
        gossip = _mesh_message("old gossip", REMOTE_PEER_ID, 1700000000000, "99" * 32)
        gossip = MessageEvent(
            key=gossip.key,
            peer_id=gossip.peer_id,
            display_name=gossip.display_name,
            timestamp_ms=gossip.timestamp_ms,
            text=gossip.text,
            provenance="gossip",
            verified=True,
            ingress="in:AA",
            hops_left=7,
        )
        await adapter.simulate_inbound(gossip)
        await wait_until(
            lambda: adapter.diagnostics()["messages_gossip_ignored"] == 1,
            timeout=3.0,
        )
        assert sink.delivered == []
    finally:
        await wiring.teardown()
