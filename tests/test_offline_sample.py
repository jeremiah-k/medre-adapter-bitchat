"""Offline example values and stopped-state declaration."""

from medre.adapters.bitchat.sample import sample_config
from medre.adapters.bitchat.stopped_declaration import declaration
from medre.config.adapters.bitchat import BitchatConfig


def test_sample_config_is_a_valid_fake_selection():
    sample = sample_config()
    assert sample.config == {"connection_type": "fake"}
    assert sample.channel == "#mesh"
    # The sample must validate as a real config for the same transport.
    BitchatConfig(adapter_id="sample", **sample.config).validate()


def test_fake_declaration_is_stateless_local():
    declared_state = declaration().coverage(
        BitchatConfig(adapter_id="b1", connection_type="fake"),
        adapter_id="b1",
    )
    assert declared_state.state_class == "stateless_local"
    assert declared_state.files == ()


def test_subprocess_declaration_reports_device_attached_and_zero_files():
    declared_state = declaration().coverage(
        BitchatConfig(adapter_id="b1", connection_type="subprocess"),
        adapter_id="b1",
    )
    assert declared_state.state_class == "device_attached"
    assert declared_state.files == ()
    assert any("backend subprocess" in note for note in declared_state.notes)
