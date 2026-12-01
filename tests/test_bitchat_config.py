"""bitchat configuration validation."""

from __future__ import annotations

import sys

import pytest

from medre.adapters.bitchat.limits import (
    FAKE_BACKEND_MODULE,
    PUBLIC_TEXT_BYTES,
)
from medre.config.adapters.bitchat import BitchatConfig
from medre.config.adapters.bitchat_errors import BitchatConfigError


def test_minimal_fake_config_validates() -> None:
    config = BitchatConfig(adapter_id="b1").validate()
    assert config.connection_type == "fake"
    assert config.channel == "#mesh"
    assert config.max_text_bytes == PUBLIC_TEXT_BYTES


def test_fake_command_spawns_bundled_backend() -> None:
    config = BitchatConfig(adapter_id="b1").validate()
    argv = config.effective_backend_command()
    assert argv[0] == sys.executable
    assert argv[1] == "-I"
    assert argv[2] == "-m"
    assert argv[3] == FAKE_BACKEND_MODULE


def test_subprocess_requires_an_explicit_command() -> None:
    with pytest.raises(BitchatConfigError, match="backend_command is required"):
        BitchatConfig(adapter_id="b1", connection_type="subprocess").validate()


def test_node_config_must_be_a_mapping() -> None:
    with pytest.raises(BitchatConfigError, match="node_config must be a mapping"):
        BitchatConfig(adapter_id="b1", node_config=None).validate()  # type: ignore[arg-type]


def test_subprocess_custom_command_is_preserved() -> None:
    config = BitchatConfig(
        adapter_id="b1",
        connection_type="subprocess",
        backend_command=["/opt/witchat", "--headless-mesh", "--no-advertise"],
    ).validate()
    assert config.effective_backend_command() == [
        "/opt/witchat",
        "--headless-mesh",
        "--no-advertise",
    ]


def test_backend_command_rejected_for_fake_selection() -> None:
    with pytest.raises(BitchatConfigError):
        BitchatConfig(
            adapter_id="b1", connection_type="fake", backend_command=["x"]
        ).validate()


def test_unknown_connection_type_rejected() -> None:
    with pytest.raises(BitchatConfigError):
        BitchatConfig(adapter_id="b1", connection_type="serial").validate()  # type: ignore[arg-type]


def test_empty_adapter_id_rejected() -> None:
    with pytest.raises(BitchatConfigError):
        BitchatConfig(adapter_id="").validate()


def test_max_text_bytes_never_exceeds_backend_bound() -> None:
    with pytest.raises(BitchatConfigError):
        BitchatConfig(adapter_id="b1", max_text_bytes=PUBLIC_TEXT_BYTES + 1).validate()


def test_max_text_bytes_bool_rejected() -> None:
    with pytest.raises(BitchatConfigError):
        BitchatConfig(adapter_id="b1", max_text_bytes=True).validate()  # type: ignore[arg-type]


def test_channel_must_be_non_empty_string() -> None:
    with pytest.raises(BitchatConfigError):
        BitchatConfig(adapter_id="b1", channel="").validate()
    with pytest.raises(BitchatConfigError):
        BitchatConfig(adapter_id="b1", channel=3).validate()  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "field",
    [
        "startup_timeout_seconds",
        "send_result_timeout_seconds",
        "shutdown_timeout_seconds",
    ],
)
def test_timeouts_must_be_positive_finite(field: str) -> None:
    with pytest.raises(BitchatConfigError):
        BitchatConfig(adapter_id="b1", **{field: 0}).validate()
    with pytest.raises(BitchatConfigError):
        BitchatConfig(adapter_id="b1", **{field: -1.0}).validate()
    with pytest.raises(BitchatConfigError):
        BitchatConfig(adapter_id="b1", **{field: float("nan")}).validate()


def test_node_config_rejects_secret_keys() -> None:
    with pytest.raises(BitchatConfigError):
        BitchatConfig(adapter_id="b1", node_config={"private_key": "x"}).validate()


def test_relay_prefix_template_validated() -> None:
    with pytest.raises(BitchatConfigError):
        BitchatConfig(adapter_id="b1", relay_prefix="{unsupported}").validate()
    BitchatConfig(adapter_id="b1", relay_prefix="{sender}: ").validate()


def test_relay_prefix_default_selects_composed_attribution() -> None:
    config = BitchatConfig(adapter_id="b1").validate()
    assert config.relay_prefix is None


def test_relay_prefix_accepts_none_and_empty_string() -> None:
    assert (
        BitchatConfig(adapter_id="b1", relay_prefix=None).validate().relay_prefix
        is None
    )
    assert BitchatConfig(adapter_id="b1", relay_prefix="").validate().relay_prefix == ""


def test_ingress_callback_bound_must_be_positive() -> None:
    with pytest.raises(BitchatConfigError):
        BitchatConfig(adapter_id="b1", max_pending_ingress_callbacks=0).validate()
