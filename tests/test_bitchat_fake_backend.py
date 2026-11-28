"""The bundled fake backend conforms to the v1 headless contract.

These tests drive the fake process directly (no adapter), pinning the
contract behaviors the adapter relies on: hello-first, goodbye-last with
radio_released, honest send admission bounds, stable-key shape, error
events for refused input, and the fake's own deterministic controls.
"""

from __future__ import annotations

import json

import pytest
from medre_bitchat_tests.helpers.backend_process import (
    FakeBackendProcess,
    make_message_payload,
)


async def test_hello_then_radio_state_on_start(fake_backend):
    hello = await fake_backend.wait_for("hello", timeout=3.0)
    assert hello["protocol"] == 1
    assert hello["node"]["peer_id"]
    state = await fake_backend.wait_for("radio_state", timeout=3.0)
    assert state["ready"] is True
    assert state["reason"]


async def test_shutdown_ends_with_goodbye_radio_released(fake_backend):
    await fake_backend.wait_for("radio_state", timeout=3.0)
    code = await fake_backend.shutdown()
    goodbye = fake_backend.lines[-1]
    assert goodbye["type"] == "goodbye"
    assert goodbye["reason"] == "requested"
    assert goodbye["radio_released"] is True
    assert code == 0


async def test_eof_ends_with_goodbye(fake_backend):
    await fake_backend.wait_for("radio_state", timeout=3.0)
    assert fake_backend.process.stdin is not None
    fake_backend.process.stdin.close()
    await fake_backend.process.wait()
    await fake_backend.drain_remaining()
    goodbye = fake_backend.lines[-1]
    assert goodbye["type"] == "goodbye"
    assert goodbye["reason"] == "eof"
    assert goodbye["radio_released"] is True


async def test_send_produces_queued_then_sent_local_with_stable_key(fake_backend):
    await fake_backend.wait_for("radio_state", timeout=3.0)
    await fake_backend.send(
        {"v": 1, "type": "send_public", "request_id": "r-1", "text": "hello mesh"}
    )
    queued = await fake_backend.wait_for("send_result", timeout=3.0)
    assert queued["state"] == "queued"
    terminal = await fake_backend.wait_for("send_result", timeout=3.0)
    assert terminal["request_id"] == "r-1"
    assert terminal["state"] == "sent_local"
    assert terminal["key"].startswith("bitchat.pub.v1:")
    assert terminal["links"] == ["fake-link-1"]


async def test_empty_body_is_invalid(fake_backend):
    await fake_backend.wait_for("radio_state", timeout=3.0)
    await fake_backend.send(
        {"v": 1, "type": "send_public", "request_id": "r-1", "text": ""}
    )
    result = await fake_backend.wait_for("send_result", timeout=3.0)
    assert result["state"] == "invalid"


async def test_oversized_body_is_too_large(fake_backend):
    await fake_backend.wait_for("radio_state", timeout=3.0)
    await fake_backend.send(
        {
            "v": 1,
            "type": "send_public",
            "request_id": "r-1",
            "text": "x" * 32769,
        }
    )
    result = await fake_backend.wait_for("send_result", timeout=3.0)
    assert result["state"] == "too_large"


async def test_configured_send_state_is_honored(fake_backend_factory):
    process = await FakeBackendProcess.spawn(send_state="no_link")
    try:
        await process.wait_for("radio_state", timeout=3.0)
        await process.send(
            {"v": 1, "type": "send_public", "request_id": "r-1", "text": "hello"}
        )
        result = await process.wait_for("send_result", timeout=3.0)
        assert result["state"] == "queued"
        result = await process.wait_for("send_result", timeout=3.0)
        assert result["state"] == "no_link"
    finally:
        await process.aclose()


async def test_unknown_type_and_bad_version_get_error_events(fake_backend):
    await fake_backend.wait_for("radio_state", timeout=3.0)
    await fake_backend.send({"v": 1, "type": "telepathy"})
    error = await fake_backend.wait_for("error", timeout=3.0)
    assert error["reason"] == "unknown_type"
    await fake_backend.send({"type": "radio_state"})
    error = await fake_backend.wait_for("error", timeout=3.0)
    assert error["reason"] == "unsupported_version"
    await fake_backend.send("not json object at all")
    error = await fake_backend.wait_for("error", timeout=3.0)
    assert error["reason"] == "not_an_object"


async def test_fake_emit_produces_message_frame(fake_backend):
    await fake_backend.wait_for("radio_state", timeout=3.0)
    await fake_backend.emit_message(text="controlled text")
    message = await fake_backend.wait_for("message", timeout=3.0)
    assert message["text"] == "controlled text"
    assert message["key"].startswith("bitchat.pub.v1:")
    assert message["provenance"] == "live"
    assert message["peer_id"] == "bb" * 8


async def test_fake_radio_state_override(fake_backend):
    await fake_backend.wait_for("radio_state", timeout=3.0)
    await fake_backend.send(
        {
            "v": 1,
            "type": "fake_radio_state",
            "ready": False,
            "reason": "controller busy",
        }
    )
    state = await fake_backend.wait_for("radio_state", timeout=3.0)
    assert state["ready"] is False
    assert state["reason"] == "controller busy"


async def test_echo_sends_emits_own_message_after_sent_local(fake_backend_factory):
    process = await FakeBackendProcess.spawn(echo_sends=True)
    try:
        await process.wait_for("radio_state", timeout=3.0)
        await process.send(
            {"v": 1, "type": "send_public", "request_id": "r-1", "text": "hello mesh"}
        )
        await process.wait_for("send_result", timeout=3.0)
        terminal = await process.wait_for("send_result", timeout=3.0)
        assert terminal["state"] == "sent_local"
        echo = await process.wait_for("message", timeout=3.0)
        # The echo carries the node's own peer id and the sent body.
        assert echo["peer_id"] == process.lines[0]["node"]["peer_id"]
        assert echo["text"] == "hello mesh"
    finally:
        await process.aclose()


async def test_make_message_payload_key_is_deterministic():
    first = make_message_payload(text="same body")
    second = make_message_payload(text="same body")
    assert first["key"] == second["key"]
    raw = json.dumps(first)
    assert "fake_emit" in raw


@pytest.mark.parametrize("state", ["overflow", "too_large", "invalid"])
async def test_configured_admission_refusal_is_not_queued(state):
    process = await FakeBackendProcess.spawn(send_state=state)
    try:
        await process.wait_for("radio_state", timeout=3.0)
        await process.send(
            {"v": 1, "type": "send_public", "request_id": "r-1", "text": "hello"}
        )
        result = await process.wait_for("send_result", timeout=3.0)
        assert result["state"] == state
        assert "key" not in result
    finally:
        await process.aclose()
