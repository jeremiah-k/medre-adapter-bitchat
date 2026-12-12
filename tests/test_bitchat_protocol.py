"""v1 NDJSON protocol parsing and encoding against the documented contract."""

from __future__ import annotations

import hashlib
import json

import pytest

from medre.adapters.bitchat import protocol
from medre.adapters.bitchat.errors import BitchatProtocolError
from medre.adapters.bitchat.limits import (
    MAX_STDIN_LINE_BYTES,
    MAX_STDOUT_LINE_BYTES,
    PUBLIC_TEXT_BYTES,
)
from medre.adapters.bitchat.protocol import (
    Goodbye,
    HelloInfo,
    MessageEvent,
    RadioState,
    SendResult,
    encode_radio_state_request,
    encode_send_public,
    encode_shutdown,
    parse_line,
)


class TestHello:
    def test_parses_full_hello(self) -> None:
        line = json.dumps(
            {
                "v": 1,
                "type": "hello",
                "protocol": 1,
                "app_version": "witchat 0.1.0",
                "node": {"peer_id": "abcd", "nickname": "node"},
                "identity": "/tmp/identity.json",
                "advertise": True,
            }
        )
        frame = parse_line(line)
        assert isinstance(frame, HelloInfo)
        assert frame.protocol == 1
        assert frame.peer_id == "abcd"
        assert frame.nickname == "node"
        assert frame.identity_path == "/tmp/identity.json"
        assert frame.advertise is True

    def test_hello_requires_node_peer_id(self) -> None:
        with pytest.raises(BitchatProtocolError):
            parse_line(json.dumps({"v": 1, "type": "hello", "protocol": 1, "node": {}}))


class TestRadioState:
    def test_parses_radio_state(self) -> None:
        frame = parse_line(
            json.dumps(
                {
                    "v": 1,
                    "type": "radio_state",
                    "ready": True,
                    "reason": "idle",
                    "advertising": True,
                    "advertising_error": None,
                    "links": 2,
                    "link_ids": ["l1"],
                    "neighbors": 1,
                    "stats": {"frames_in": 3, "messages_in": 1},
                }
            )
        )
        assert isinstance(frame, RadioState)
        assert frame.ready is True
        assert frame.reason == "idle"
        assert frame.links == 2
        assert frame.neighbors == 1
        assert frame.stats == {"frames_in": 3, "messages_in": 1}

    def test_radio_state_requires_boolean_ready(self) -> None:
        with pytest.raises(BitchatProtocolError):
            parse_line(json.dumps({"v": 1, "type": "radio_state", "ready": "yes"}))


class TestMessage:
    def test_parses_live_message(self) -> None:
        frame = parse_line(
            json.dumps(
                {
                    "v": 1,
                    "type": "message",
                    "key": "bitchat.pub.v1:abcd:1700000000000:" + "0a" * 32,
                    "peer_id": "abcd",
                    "display_name": "nick",
                    "timestamp_ms": 1700000000000,
                    "text": "hello",
                    "provenance": "live",
                    "verified": True,
                    "ingress": "in:AA",
                    "hops_left": 7,
                }
            )
        )
        assert isinstance(frame, MessageEvent)
        assert frame.key.startswith("bitchat.pub.v1:")
        assert frame.provenance == "live"
        assert frame.verified is True
        assert frame.ingress == "in:AA"
        assert frame.hops_left == 7

    def test_gossip_and_null_verified_parse(self) -> None:
        frame = parse_line(
            json.dumps(
                {
                    "v": 1,
                    "type": "message",
                    "key": "bitchat.pub.v1:abcd:1700000000000:" + "0a" * 32,
                    "peer_id": "abcd",
                    "timestamp_ms": 1700000000000,
                    "text": "old news",
                    "provenance": "gossip",
                    "verified": None,
                }
            )
        )
        assert isinstance(frame, MessageEvent)
        assert frame.provenance == "gossip"
        assert frame.verified is None

    def test_rejects_foreign_provenance(self) -> None:
        with pytest.raises(BitchatProtocolError):
            parse_line(
                json.dumps(
                    {
                        "v": 1,
                        "type": "message",
                        "key": "k",
                        "peer_id": "abcd",
                        "timestamp_ms": 1,
                        "text": "x",
                        "provenance": "carrier-pigeon",
                    }
                )
            )

    def test_rejects_non_string_text(self) -> None:
        with pytest.raises(BitchatProtocolError):
            parse_line(
                json.dumps(
                    {
                        "v": 1,
                        "type": "message",
                        "key": "k",
                        "peer_id": "abcd",
                        "timestamp_ms": 1,
                        "text": 42,
                        "provenance": "live",
                    }
                )
            )

    def test_verified_absent_parses_as_unknown(self) -> None:
        frame = parse_line(
            json.dumps(
                {
                    "v": 1,
                    "type": "message",
                    "key": self._matching_key("abcd", 1700000000000, "x"),
                    "peer_id": "abcd",
                    "timestamp_ms": 1700000000000,
                    "text": "x",
                    "provenance": "live",
                }
            )
        )
        assert isinstance(frame, MessageEvent)
        assert frame.verified is None

    @pytest.mark.parametrize("wire_verified", ["false", 0])
    def test_rejects_non_boolean_verified(self, wire_verified: object) -> None:
        record = {
            "v": 1,
            "type": "message",
            "key": self._matching_key("abcd", 1700000000000, "x"),
            "peer_id": "abcd",
            "timestamp_ms": 1700000000000,
            "text": "x",
            "provenance": "live",
            "verified": wire_verified,
        }
        with pytest.raises(BitchatProtocolError) as excinfo:
            parse_line(json.dumps(record))
        assert "verified" in str(excinfo.value)

    @staticmethod
    def _matching_key(peer_id: str, timestamp_ms: int, text: str) -> str:
        digest = hashlib.sha256(text.encode("utf-8")).hexdigest()
        return f"bitchat.pub.v1:{peer_id}:{timestamp_ms}:{digest}"


class TestSendResult:
    def test_parses_sent_local(self) -> None:
        frame = parse_line(
            json.dumps(
                {
                    "v": 1,
                    "type": "send_result",
                    "request_id": "r-7",
                    "state": "sent_local",
                    "key": "bitchat.pub.v1:abcd:1:" + "0b" * 32,
                    "links": ["l1", "l2"],
                }
            )
        )
        assert isinstance(frame, SendResult)
        assert frame.state == "sent_local"
        assert frame.links == ("l1", "l2")
        assert frame.key is not None

    @pytest.mark.parametrize("missing", ["links", "key"])
    def test_rejects_completed_handoff_without_evidence(self, missing):
        result = {
            "v": 1,
            "type": "send_result",
            "request_id": "r-7",
            "state": "sent_local",
            "key": "bitchat.pub.v1:abcd:1:" + "0b" * 32,
            "links": ["l1"],
        }
        result.pop(missing)
        with pytest.raises(BitchatProtocolError, match="sent_local requires"):
            parse_line(json.dumps(result))

    def test_parses_partial_links_per_frame(self) -> None:
        frame = parse_line(
            json.dumps(
                {
                    "v": 1,
                    "type": "send_result",
                    "request_id": "r-8",
                    "state": "partial",
                    "links_per_frame": [["l1"], ["l2"]],
                }
            )
        )
        assert isinstance(frame, SendResult)
        assert frame.state == "partial"
        assert frame.links_per_frame == (("l1",), ("l2",))

    def test_rejects_unknown_state(self) -> None:
        with pytest.raises(BitchatProtocolError):
            parse_line(
                json.dumps(
                    {"v": 1, "type": "send_result", "request_id": "r", "state": "vibes"}
                )
            )

    def test_queued_is_a_known_non_terminal_state(self) -> None:
        frame = parse_line(
            json.dumps(
                {"v": 1, "type": "send_result", "request_id": "r", "state": "queued"}
            )
        )
        assert isinstance(frame, SendResult)
        assert frame.state == "queued"
        assert "queued" not in protocol.TERMINAL_SEND_STATES


class TestGoodbyeAndError:
    def test_parses_goodbye(self) -> None:
        frame = parse_line(
            json.dumps(
                {
                    "v": 1,
                    "type": "goodbye",
                    "reason": "requested",
                    "radio_released": True,
                    "os_held_links": [],
                }
            )
        )
        assert isinstance(frame, Goodbye)
        assert frame.radio_released is True
        assert frame.reason == "requested"

    def test_rejects_foreign_goodbye_reason(self) -> None:
        with pytest.raises(BitchatProtocolError):
            parse_line(
                json.dumps(
                    {
                        "v": 1,
                        "type": "goodbye",
                        "reason": "whatever",
                        "radio_released": True,
                    }
                )
            )

    def test_parses_error_with_request_id(self) -> None:
        frame = parse_line(
            json.dumps(
                {
                    "v": 1,
                    "type": "error",
                    "reason": "line_too_large",
                    "request_id": "r-1",
                }
            )
        )
        assert frame.request_id == "r-1"


class TestRefusals:
    def test_malformed_json_refused(self) -> None:
        with pytest.raises(BitchatProtocolError):
            parse_line("{not json")

    def test_missing_version_refused(self) -> None:
        with pytest.raises(BitchatProtocolError):
            parse_line(json.dumps({"type": "radio_state"}))

    def test_wrong_version_refused(self) -> None:
        with pytest.raises(BitchatProtocolError):
            parse_line(json.dumps({"v": 2, "type": "radio_state"}))

    def test_unknown_type_refused(self) -> None:
        with pytest.raises(BitchatProtocolError):
            parse_line(json.dumps({"v": 1, "type": "telepathy"}))

    def test_stdout_accepts_json_expansion_of_a_maximum_body(self) -> None:
        text = "\u0001" * PUBLIC_TEXT_BYTES
        line = json.dumps(
            {
                "v": 1,
                "type": "message",
                "key": f"bitchat.pub.v1:{'aa' * 8}:1:{'bb' * 32}",
                "peer_id": "aa" * 8,
                "timestamp_ms": 1,
                "text": text,
                "provenance": "live",
            }
        )
        assert len(line) > MAX_STDIN_LINE_BYTES
        parsed = parse_line(line)
        assert isinstance(parsed, MessageEvent)
        assert parsed.text == text

    def test_oversized_line_refused(self) -> None:
        big = json.dumps(
            {"v": 1, "type": "radio_state", "pad": "x" * (MAX_STDOUT_LINE_BYTES + 10)}
        )
        with pytest.raises(BitchatProtocolError, match="line exceeds"):
            parse_line(big)


class TestEncoding:
    def test_encode_send_public(self) -> None:
        line = encode_send_public("medre-send-1", "hello mesh")
        raw = json.loads(line)
        assert raw == {
            "v": 1,
            "type": "send_public",
            "request_id": "medre-send-1",
            "text": "hello mesh",
        }

    def test_encode_send_public_refuses_invalid_utf8(self) -> None:
        with pytest.raises(BitchatProtocolError, match="not valid UTF-8"):
            encode_send_public("r", "\ud800")

    def test_encode_send_public_refuses_oversized_line(self) -> None:
        with pytest.raises(BitchatProtocolError):
            encode_send_public("r", "x" * (MAX_STDIN_LINE_BYTES))

    def test_encode_radio_state_and_shutdown(self) -> None:
        assert json.loads(encode_radio_state_request()) == {
            "v": 1,
            "type": "radio_state",
        }
        assert json.loads(encode_shutdown()) == {"v": 1, "type": "shutdown"}


@pytest.mark.parametrize(
    "frame",
    [
        {"v": True, "type": "error"},
        {"v": 1.0, "type": "error"},
        {"v": 1, "type": []},
        {"v": 1, "type": "send_result", "request_id": "r", "state": []},
        {"v": 1, "type": "goodbye", "reason": {}, "radio_released": True},
    ],
)
def test_malformed_discriminators_are_protocol_errors(frame: dict) -> None:
    with pytest.raises(BitchatProtocolError):
        parse_line(json.dumps(frame))


def test_decoder_recursion_failure_is_protocol_error(monkeypatch) -> None:
    def reject_depth(line: str) -> None:
        raise RecursionError("decoder nesting limit")

    monkeypatch.setattr(protocol.json, "loads", reject_depth)
    with pytest.raises(BitchatProtocolError):
        parse_line('{"v":1,"type":"error"}')


@pytest.mark.parametrize(
    ("field", "value"),
    [("peer_id", "bb" * 8), ("timestamp_ms", 43), ("text", "\ud800")],
)
def test_rejects_inconsistent_message_identity_or_invalid_text(field, value):
    frame = {
        "v": 1,
        "type": "message",
        "key": f"bitchat.pub.v1:{'aa' * 8}:42:{'bb' * 32}",
        "peer_id": "aa" * 8,
        "timestamp_ms": 42,
        "text": "body",
        "provenance": "live",
    }
    frame[field] = value
    with pytest.raises(BitchatProtocolError):
        parse_line(json.dumps(frame))


def test_render_budget_keeps_longest_prefix_that_fits_escaped_wire():
    from medre.adapters.bitchat.protocol import fit_send_text, new_send_request_id

    request_id = new_send_request_id()
    source = "\x01" * 20000
    fitted = fit_send_text(source)
    assert source.startswith(fitted)
    assert len(fitted) < len(source)
    assert (
        len(encode_send_public(request_id, fitted).encode("utf-8"))
        <= MAX_STDIN_LINE_BYTES
    )
    with pytest.raises(BitchatProtocolError):
        encode_send_public(request_id, fitted + source[0])


def test_error_does_not_quote_backend_payload():
    secret = "private message that should not appear in an error"
    with pytest.raises(BitchatProtocolError) as caught:
        parse_line(json.dumps({"v": {"untrusted": secret}}))
    assert secret not in str(caught.value)


@pytest.mark.parametrize("known", [True, False, None])
def test_goodbye_census_completeness_is_independent_of_release(known):
    raw = {
        "v": 1,
        "type": "goodbye",
        "reason": "requested",
        "radio_released": True,
        "os_held_links": [],
    }
    if known is not None:
        raw["os_held_links_known"] = known
    result = parse_line(json.dumps(raw))
    assert isinstance(result, Goodbye)
    assert result.radio_released is True
    assert result.os_held_links_known is known


def test_send_size_includes_newline():
    overhead = len(encode_send_public("r", "").encode("utf-8")) + 1
    text = "x" * (MAX_STDIN_LINE_BYTES - overhead)
    assert len((encode_send_public("r", text) + "\n").encode()) == MAX_STDIN_LINE_BYTES
    with pytest.raises(BitchatProtocolError, match="stdin bound"):
        encode_send_public("r", text + "x")
