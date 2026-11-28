"""Boundary tests enforcing isolation between core and this adapter.

These tests verify:
- Core does not import the bitchat adapter.
- The bitchat adapter does not import other adapters or routing/planning.
- The codec stays pure (no route/plan/deliver/publish).
- The adapter imports no third-party SDKs (the subprocess backend needs
  none — the SDK-free import guard).
"""

from __future__ import annotations

import ast
import re

from medre.core.events.canonical import CanonicalEvent

from medre.adapters.bitchat.codec import BitchatCodec


def _read_module_source(module) -> str:
    with open(module.__file__) as handle:
        return handle.read()


def _module_imports(module):
    tree = ast.parse(_read_module_source(module))
    found = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            found.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            found.append(node.module)
    return found


class TestCoreIsolation:
    def test_core_engine_does_not_import_bitchat(self) -> None:
        import medre.core.engine.pipeline as pipeline_mod

        assert "bitchat" not in _read_module_source(pipeline_mod).lower()

    def test_core_rendering_does_not_import_bitchat(self) -> None:
        import medre.core.rendering.renderer as renderer_mod

        assert "bitchat" not in _read_module_source(renderer_mod).lower()

    def test_core_contracts_do_not_import_bitchat(self) -> None:
        import medre.core.contracts.adapter as adapter_mod

        assert "bitchat" not in _read_module_source(adapter_mod).lower()


class TestCrossAdapterIsolation:
    def test_adapter_does_not_import_other_adapters(self) -> None:
        import medre.adapters.bitchat.adapter as adapter_mod

        imports = " ".join(_module_imports(adapter_mod)).lower()
        for other in (
            "matrix",
            "meshtastic",
            "lxmf",
            "meshcore",
            "xmpp",
            "simplexchat",
        ):
            assert other not in imports

    def test_codec_does_not_import_other_adapters(self) -> None:
        import medre.adapters.bitchat.codec as codec_mod

        imports = " ".join(_module_imports(codec_mod)).lower()
        for other in (
            "matrix",
            "meshtastic",
            "lxmf",
            "meshcore",
            "xmpp",
            "simplexchat",
        ):
            assert other not in imports

    def test_transport_does_not_import_other_adapters(self) -> None:
        import medre.adapters.bitchat.transport as transport_mod

        imports = " ".join(_module_imports(transport_mod)).lower()
        for other in (
            "matrix",
            "meshtastic",
            "lxmf",
            "meshcore",
            "xmpp",
            "simplexchat",
        ):
            assert other not in imports

    def test_fake_adapter_does_not_import_other_adapters(self) -> None:
        import medre.adapters.fakes.bitchat as fake_mod

        imports = " ".join(_module_imports(fake_mod)).lower()
        for other in (
            "matrix",
            "meshtastic",
            "lxmf",
            "meshcore",
            "xmpp",
            "simplexchat",
        ):
            assert other not in imports


class TestAdapterIsolation:
    def test_adapter_does_not_route_plan_or_store(self) -> None:
        import medre.adapters.bitchat.adapter as adapter_mod

        source = _read_module_source(adapter_mod)
        assert "Router" not in source
        assert "RouteSource" not in source
        assert "RouteTarget" not in source
        assert "SQLiteStorage" not in source

    def test_codec_is_pure(self) -> None:
        codec = BitchatCodec("bitchat-1", "#mesh")
        assert not hasattr(codec, "route")
        assert not hasattr(codec, "plan")
        assert not hasattr(codec, "deliver")
        assert not hasattr(codec, "publish")

    def test_codec_source_has_no_route_or_deliver_definitions(self) -> None:
        import medre.adapters.bitchat.codec as codec_mod

        source = _read_module_source(codec_mod)
        method_defs = re.findall(r"def\s+(\w+)", source)
        assert "route" not in method_defs
        assert "deliver" not in method_defs
        assert "plan" not in method_defs


class TestSdkFreeImportGuard:
    """The adapter owns subprocess knowledge only — no third-party SDKs."""

    _ALLOWED_ROOTS = {
        "medre",
        "__future__",
        "asyncio",
        "json",
        "logging",
        "sys",
        "dataclasses",
        "typing",
        "collections",
        "time",
        "re",
        "argparse",
        "hashlib",
        "uuid",
        "datetime",
        "pathlib",
        "abc",
        "enum",
        "math",
        "contextlib",
        "types",
        "functools",
        "itertools",
        "warnings",
        "copy",
    }

    def _assert_sdk_free(self, module) -> None:
        for import_name in _module_imports(module):
            root = import_name.split(".")[0]
            assert root in self._ALLOWED_ROOTS, (
                f"{module.__name__} imports {import_name!r}; the bitchat "
                "adapter must stay SDK-free (stdlib + medre only)"
            )

    def test_adapter_modules_are_sdk_free(self) -> None:
        import medre.adapters.bitchat.adapter as adapter_mod
        import medre.adapters.bitchat.attribution as attribution_mod
        import medre.adapters.bitchat.codec as codec_mod
        import medre.adapters.bitchat.event_shape as event_shape_mod
        import medre.adapters.bitchat.identity as identity_mod
        import medre.adapters.bitchat.limits as limits_mod
        import medre.adapters.bitchat.packet_classifier as classifier_mod
        import medre.adapters.bitchat.plugin as plugin_mod
        import medre.adapters.bitchat.protocol as protocol_mod
        import medre.adapters.bitchat.renderer as renderer_mod
        import medre.adapters.bitchat.sample as sample_mod
        import medre.adapters.bitchat.stopped_declaration as stopped_mod
        import medre.adapters.bitchat.transport as transport_mod

        for module in (
            adapter_mod,
            codec_mod,
            identity_mod,
            limits_mod,
            classifier_mod,
            plugin_mod,
            protocol_mod,
            renderer_mod,
            transport_mod,
            attribution_mod,
            event_shape_mod,
            sample_mod,
            stopped_mod,
        ):
            self._assert_sdk_free(module)

    def test_fake_backend_is_sdk_free(self) -> None:
        import medre.adapters.bitchat.fake_backend as fake_backend_mod

        self._assert_sdk_free(fake_backend_mod)

    def test_config_modules_are_sdk_free(self) -> None:
        import medre.config.adapters.bitchat as config_mod
        import medre.config.adapters.bitchat_errors as errors_mod
        import medre.config.adapters.bitchat_runtime as runtime_mod

        for module in (config_mod, runtime_mod, errors_mod):
            self._assert_sdk_free(module)


class TestFakeAdapterSmokeContract:
    def test_fake_make_event_is_smoke_source_ready(self) -> None:
        from medre.core.events.kinds import EventKind

        from medre.adapters.fakes.bitchat import FakeBitchatAdapter

        adapter = FakeBitchatAdapter(adapter_id="smoke-bitchat")
        event = adapter.make_event(text="smoke", event_kind=EventKind.MESSAGE_TEXT)
        assert isinstance(event, CanonicalEvent)
        assert event.source_adapter == "smoke-bitchat"
        assert event.source_channel_id == "#mesh"
        assert adapter._config.connection_type == "fake"

    def test_fake_config_defaults_to_fake_selection(self) -> None:
        from medre.adapters.fakes.bitchat import FakeBitchatAdapter

        adapter = FakeBitchatAdapter()
        assert adapter.adapter_id == "fake_bitchat"
