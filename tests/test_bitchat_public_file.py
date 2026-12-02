"""Public file evidence through the subprocess and SQLite admission seams."""

from __future__ import annotations

import base64
import hashlib
import json
from dataclasses import replace
from unittest.mock import AsyncMock

import pytest
from medre.core.events.attachments import attachment_descriptor_from_event_payload
from medre.core.events.delivery import DeliveryAttemptProvenance
from medre.core.events.kinds import EventKind
from medre.core.ingress.content import (
    AttachmentPolicyState,
    AttachmentRuntimeSeam,
    AttachmentTransferPermits,
)
from medre.core.rendering.renderer import RenderingContext
from medre.core.storage.sqlite.storage import SQLiteStorage, StorageAttachmentAccess
from medre_bitchat_tests.helpers.async_utils import wait_until
from medre_bitchat_tests.helpers.running_adapter import running_adapter
from msgspec import structs

from medre.adapters.bitchat.errors import BitchatProtocolError
from medre.adapters.bitchat.protocol import FileEvent, parse_line
from medre.adapters.bitchat.renderer import BitchatRenderer
from medre.config.adapters.bitchat import BitchatConfig


def _file_frame(**overrides):
    return {
        "v": 1,
        "type": "file",
        "key": "bitchat.file.v1:" + "bb" * 8 + ":1700000000000:" + "cd" * 32,
        "peer_id": "bb" * 8,
        "timestamp_ms": 1700000000000,
        "filename": "note.bin",
        "mime_type": "application/octet-stream",
        "kind": "file",
        "data_b64": base64.b64encode(b"synthetic file").decode(),
        "provenance": "live",
        "verified": True,
        **overrides,
    }


@pytest.mark.parametrize(
    "fields",
    [
        {"verified": False},
        {"peer_id": "cc" * 8},
        {"filename": "../sample.bin"},
        {"data_b64": "!"},
        {"kind": "unknown"},
    ],
)
def test_file_protocol_refuses_invalid_evidence(fields):
    with pytest.raises(BitchatProtocolError):
        parse_line(json.dumps(_file_frame(**fields)))


@pytest.mark.parametrize(
    ("enabled", "deferred"), [(False, False), (True, False), (True, True)]
)
async def test_public_file_admits_bytes_atomically_when_policy_allows(
    make_adapter_context, feedback_collector, enabled, deferred
):
    storage = SQLiteStorage(":memory:")
    await storage.initialize()
    policy = AttachmentPolicyState(enabled, 1024, 1)
    seam = AttachmentRuntimeSeam(
        policy,
        AttachmentTransferPermits(max_concurrent=1, acquire_timeout_seconds=1),
        StorageAttachmentAccess(storage, policy),
    )
    admitted = []

    async def admit(event, provenance, *, attachment=None):
        result = await storage.admit_ingress(
            event, None, provenance, attachment=attachment
        )
        admitted.append(result)
        return result

    def context(adapter_id):
        return replace(
            make_adapter_context(adapter_id), attachments=seam, admit_inbound=admit
        )

    try:
        async with running_adapter(
            context,
            backend={"public_files": True, "send_delay_ms": 500 if deferred else 0},
            send_result_timeout_seconds=0.2 if deferred else 5.0,
        ) as adapter:
            assert adapter._capabilities.attachments
            stdin = adapter._transport._running_stdin()
            stdin.write(
                (json.dumps(_file_frame(type="fake_emit_file")) + "\n").encode()
            )
            await stdin.drain()
            assert await wait_until(lambda: bool(admitted))
            event_id = admitted[0].event_id
            read = await storage.read_event_for_ingress(event_id)
            assert read.event is not None
            assert read.event.event_kind == EventKind.MESSAGE_FILE
            attachment = attachment_descriptor_from_event_payload(read.event.payload)
            assert attachment is not None
            if not enabled:
                assert attachment.unavailable_reason == "policy_disabled"
                assert await storage.attachment_retained_bytes() == 0
                return
            expected = "sha256:" + hashlib.sha256(b"synthetic file").hexdigest()
            assert attachment.content_ref == expected
            renderer = BitchatRenderer(configs={"b1": BitchatConfig(adapter_id="b1")})
            render_context = RenderingContext(
                target_adapter="b1",
                target_platform="bitchat",
                target_channel="#mesh",
                delivery_strategy="direct",
            )
            captioned = structs.replace(
                read.event, payload={**read.event.payload, "body": "an author caption"}
            )
            with pytest.raises(ValueError, match="cannot carry an author caption"):
                await renderer.render(captioned, render_context)
            result = await renderer.render(read.event, render_context)
            assert "data_b64" not in result.payload
            provenance = DeliveryAttemptProvenance(
                event_id=event_id,
                delivery_plan_id="plan-file",
                outbox_id="outbox-file",
                attempt_number=1,
                target_adapter="b1",
                target_channel="#mesh",
                source="live",
            )
            result = replace(result, attempt_provenance=provenance)
            handoff = await adapter.deliver(result)
            if deferred:
                assert handoff.disposition == "deferred"
                assert await wait_until(lambda: bool(feedback_collector.feedback))
                (finalized,) = feedback_collector.feedback
                assert finalized.attempt_provenance == provenance
                handoff = finalized.handoff
            assert handoff.confirmation_level == "local_transport"
            assert handoff.native_message_id.startswith("bitchat.file.v1:")
    finally:
        await storage.close()


async def test_gossip_files_do_not_enter_durable_admission(make_adapter_context):
    admit = AsyncMock()

    def context(adapter_id):
        return replace(make_adapter_context(adapter_id), admit_inbound=admit)

    async with running_adapter(context, backend={"public_files": True}) as adapter:
        frame = parse_line(json.dumps(_file_frame(provenance="gossip")))
        assert isinstance(frame, FileEvent)
        assert adapter._schedule_message(frame) is None
        admit.assert_not_awaited()


def test_maximum_file_fits_stdout_contract():
    from medre.adapters.bitchat.limits import MAX_STDOUT_LINE_BYTES, PUBLIC_FILE_BYTES

    data = b"x" * PUBLIC_FILE_BYTES
    line = json.dumps(_file_frame(data_b64=base64.b64encode(data).decode())) + "\n"
    assert len(line.encode()) <= MAX_STDOUT_LINE_BYTES
    frame = parse_line(line)
    assert isinstance(frame, FileEvent)
    assert frame.data == data
