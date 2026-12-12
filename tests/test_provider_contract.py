"""Public fake and native-schema seams owned by this provider."""

import copy
import json
from pathlib import Path

import jsonschema
from medre.testing.fakes import assert_fake_contract

from medre.adapters.bitchat.codec import BitchatCodec
from medre.adapters.bitchat.plugin import adapter_spec
from medre.adapters.bitchat.protocol import FileEvent, MessageEvent


def test_fake_conforms_to_explicit_core_calls():
    assert_fake_contract(adapter_spec())


def test_native_schema_example_and_reader_agree():
    spec = adapter_spec()
    schemas = Path(__file__).resolve().parents[1] / "docs/schemas"
    schema = json.loads(
        (schemas / "bitchat-native-metadata.schema.json").read_text(encoding="utf-8")
    )
    example = json.loads(
        (schemas / "examples/bitchat-native-metadata-example.json").read_text(
            encoding="utf-8"
        )
    )
    jsonschema.Draft202012Validator.check_schema(schema)
    jsonschema.validate(example, schema)
    reader = spec.native_namespace_reader.load()
    assert reader(example) == example["bitchat"]
    future = copy.deepcopy(example)
    future["bitchat"]["schema_version"] += 1
    assert reader(future) == {}
    assert spec.versioned_namespace_reader.load()(future) == future["bitchat"]


def _published_schema() -> dict:
    schemas = Path(__file__).resolve().parents[1] / "docs/schemas"
    schema = json.loads(
        (schemas / "bitchat-native-metadata.schema.json").read_text(encoding="utf-8")
    )
    jsonschema.Draft202012Validator.check_schema(schema)
    return schema


def test_native_schema_gate_description_names_every_never_encoded_class():
    gate = _published_schema()["$defs"]["BitchatEvent"]["properties"]["gate"]
    for refused in (
        "echo",
        "gossip",
        "failed-authorship",
        "empty-text",
        "malformed-key",
    ):
        assert refused in gate["description"], gate["description"]


def test_codec_metadata_validates_against_published_schema():
    schema = _published_schema()
    text = MessageEvent(
        key="bitchat.pub.v1:" + "aa" * 8 + ":1700000000000:" + "ab" * 32,
        peer_id="aa" * 8,
        display_name="peer",
        timestamp_ms=1700000000000,
        text="hello",
        provenance="live",
        verified=True,
        ingress="in:AA",
        hops_left=3,
    )
    file = FileEvent(
        key="bitchat.file.v1:" + "bb" * 8 + ":1700000000001:" + "cd" * 32,
        peer_id="bb" * 8,
        display_name=None,
        timestamp_ms=1700000000001,
        kind="file",
        filename="note.bin",
        mime_type="application/octet-stream",
        data=b"payload",
        provenance="live",
        verified=True,
        ingress="in:AA",
        hops_left=2,
    )
    codec = BitchatCodec(adapter_id="b1", channel="#mesh")
    for native_event in (text, file):
        canonical = codec.decode(native_event)
        jsonschema.validate(canonical.metadata.native.data, schema)


def test_direct_factory_import_does_not_quarantine_provider(tmp_path):
    import subprocess
    import sys

    result = subprocess.run(
        [
            sys.executable,
            "-I",
            "-c",
            "from medre.adapters.bitchat.plugin import adapter_spec; from medre.adapter_registry import registered_transports, adapter_discovery_failures; assert 'bitchat' in registered_transports(), adapter_discovery_failures()",
        ],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert result.returncode == 0, result.stderr
