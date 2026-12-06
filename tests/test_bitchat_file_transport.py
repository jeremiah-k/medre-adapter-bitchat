"""Exercise file framing and startup admission with a real subprocess."""

from __future__ import annotations

import asyncio
import logging
import sys
from unittest.mock import AsyncMock

import pytest
from medre_bitchat_tests.helpers.async_utils import wait_until

from medre.adapters.bitchat.limits import PUBLIC_FILE_BYTES
from medre.adapters.bitchat.protocol import FileEvent, MessageEvent
from medre.adapters.bitchat.transport import BitchatSubprocessTransport


@pytest.mark.asyncio
async def test_maximum_file_waits_for_startup_handshake() -> None:
    script = """
import base64, json, sys

def emit(**frame):
    print(json.dumps(dict(v=1, **frame)), flush=True)

emit(type="hello", protocol=1, node={"peer_id":"aa"*8}, public_file_max_bytes=98304)
file = dict(type="file", key="bitchat.file.v1:"+"bb"*8+":1700000000000:"+"cd"*32,
    peer_id="bb"*8, timestamp_ms=1700000000000, filename="note.bin",
    mime_type="application/octet-stream", kind="file", provenance="live",
    verified=True, data_b64=base64.b64encode(b"x"*98304).decode())
emit(**file)
emit(type="radio_state", ready=True)
emit(type="hello", protocol=1, node={"peer_id":"cc"*8}, public_file_max_bytes=1024)
emit(**file)
for line in sys.stdin:
    if json.loads(line)["type"] == "shutdown":
        emit(type="goodbye", reason="requested", radio_released=True, os_held_links=[])
        break
"""
    received: list[MessageEvent | FileEvent] = []
    errors: list[str] = []
    delivered = asyncio.Event()
    started = False

    def observe(frame: MessageEvent | FileEvent) -> None:
        assert started
        received.append(frame)
        delivered.set()

    transport = BitchatSubprocessTransport(
        command=[sys.executable, "-c", script],
        logger=logging.getLogger(__name__),
        on_message=observe,
        on_protocol_error=errors.append,
    )
    try:
        await transport.start(5)
        started = True
        await asyncio.wait_for(delivered.wait(), 5)
        (frame,) = received
        assert isinstance(frame, FileEvent)
        assert frame.data == b"x" * PUBLIC_FILE_BYTES
        assert transport.hello is not None
        assert transport.hello.peer_id == "aa" * 8
        assert transport.hello.public_file_max_bytes == PUBLIC_FILE_BYTES
        assert errors == [
            "message preceded backend handshake",
            "duplicate backend hello",
        ]
    finally:
        await transport.stop(5)


@pytest.mark.asyncio
async def test_admission_close_fences_a_command_waiting_for_pipe_drain(
    monkeypatch,
) -> None:
    from medre.adapters.bitchat.errors import BitchatSendError

    script = """
import json, sys
print(json.dumps(dict(v=1, type="hello", protocol=1, node={"peer_id":"aa"*8})), flush=True)
print(json.dumps(dict(v=1, type="radio_state", ready=True)), flush=True)
for line in sys.stdin:
    assert json.loads(line)["type"] == "shutdown"
    print(json.dumps(dict(v=1, type="goodbye", reason="requested", radio_released=True, os_held_links=[])), flush=True)
    break
"""
    transport = BitchatSubprocessTransport(
        command=[sys.executable, "-c", script],
        logger=logging.getLogger(__name__),
        on_message=lambda event: None,
    )
    await transport.start(5)
    stdin = transport._running_stdin()
    original_drain = stdin.drain
    entered, release = asyncio.Event(), asyncio.Event()

    async def paused_drain():
        entered.set()
        await release.wait()
        await original_drain()

    monkeypatch.setattr(stdin, "drain", paused_drain)
    grant = AsyncMock()
    send = asyncio.create_task(
        transport.send_public("not admitted", before_submit=grant)
    )
    try:
        await asyncio.wait_for(entered.wait(), 5)
        transport.close_admission()
        release.set()
        with pytest.raises(BitchatSendError, match="not running") as refused:
            await send
        assert refused.value.transient
        grant.assert_not_awaited()
        assert not transport._pending
    finally:
        release.set()
        await asyncio.gather(send, return_exceptions=True)
        monkeypatch.setattr(stdin, "drain", original_drain)
        await transport.stop(5)
    assert transport.returncode == 0


@pytest.mark.asyncio
async def test_exited_backend_retires_capabilities_before_stdout_is_drained() -> None:
    script = """
import json, sys

def emit(**frame):
    print(json.dumps(dict(v=1, **frame)), flush=True)

emit(type="hello", protocol=1, node={"peer_id":"aa"*8}, public_file_max_bytes=98304)
emit(type="radio_state", ready=True)
sys.stdin.readline()
emit(type="message", key="bitchat.pub.v1:"+"bb"*8+":1700000000000:"+"cd"*32,
    peer_id="bb"*8, timestamp_ms=1700000000000, text="pending", provenance="live")
"""
    transport = BitchatSubprocessTransport(
        command=[sys.executable, "-c", script],
        logger=logging.getLogger(__name__),
        on_message=lambda event: None,
    )
    try:
        await transport.start(5)
        assert transport.running
        assert transport.hello is not None
        assert transport.hello.public_file_max_bytes == PUBLIC_FILE_BYTES

        transport._message_dispatch.clear()
        transport._running_stdin().write(b"exit\n")
        assert await wait_until(lambda: transport.returncode is not None)
        assert transport._reader_task is not None
        assert not transport._reader_task.done()
        assert not transport.running
    finally:
        transport._message_dispatch.set()
        await transport.stop(5)


@pytest.mark.asyncio
async def test_terminal_text_receipt_requires_the_local_sender() -> None:
    script = """
import json, sys

def emit(**frame):
    print(json.dumps(dict(v=1, **frame)), flush=True)

emit(type="hello", protocol=1, node={"peer_id":"aa"*8})
emit(type="radio_state", ready=True)
for line in sys.stdin:
    command = json.loads(line)
    if command["type"] == "shutdown":
        emit(type="goodbye", reason="requested", radio_released=True, os_held_links=[])
        break
    emit(type="send_result", request_id=command["request_id"], state="queued")
    emit(type="send_result", request_id=command["request_id"], state="sent_local",
        key="bitchat.pub.v1:"+"bb"*8+":1700000000000:"+"cd"*32,
        links=["out:peer"], frames=1)
"""
    errors: list[str] = []
    transport = BitchatSubprocessTransport(
        command=[sys.executable, "-c", script],
        logger=logging.getLogger(__name__),
        on_message=lambda event: None,
        on_protocol_error=errors.append,
    )
    try:
        await transport.start(5)
        request_id = await transport.send_public("hello")
        result = await transport.wait_send(request_id, 5)
        assert result.state == "uncertain"
        assert errors == ["send result does not match the submitted command"]
    finally:
        await transport.stop(5)
