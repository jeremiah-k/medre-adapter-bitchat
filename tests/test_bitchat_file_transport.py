"""Exercise file framing and startup admission with a real subprocess."""

from __future__ import annotations

import asyncio
import logging
import sys

import pytest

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
