"""Native identity validation rejects malformed backend keys without raising."""

import pytest

from medre.adapters.bitchat.identity import parse_message_key


@pytest.mark.parametrize("timestamp", ["123\n", "١٢٣", "9" * 5000])
def test_invalid_timestamp_returns_none(timestamp: str) -> None:
    assert parse_message_key(f"bitchat.pub.v1:cc:{timestamp}:" + "aa" * 32) is None


def test_full_key_required() -> None:
    key = "bitchat.pub.v1:cc:1700000000000:" + "aa" * 32
    parsed = parse_message_key(key)
    assert parsed is not None and parsed.timestamp_ms == 1700000000000
    assert parse_message_key(key + "\n") is None
