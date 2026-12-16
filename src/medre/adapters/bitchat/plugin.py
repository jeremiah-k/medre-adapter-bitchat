"""Declarative registration for the separately distributed adapter.

The bitchat adapter has no Python SDK: its backend is the operator-supplied
Witchat headless binary (or the bundled deterministic fake) spawned as a
local subprocess. ``distribution``, ``import_names``, ``sdk_import_roots``
and ``dependency_probe`` are therefore empty/``None`` — SDK-free discovery
never looks for a package that does not exist, and the backend's presence
is checked honestly at ``start()`` with an actionable connection error.
"""

from medre.adapter_spec import AdapterSpec, SymbolRef

from medre import adapter_spec as registration


def adapter_spec() -> AdapterSpec:
    native_setup = (
        registration.NativeSetupField(
            "connection_type",
            "Backend selection",
            choices=("fake", "subprocess"),
        ),
        registration.NativeSetupField(
            "channel",
            "Public mesh room (the adapter serves exactly one)",
            required=True,
        ),
        registration.NativeSetupField(
            "backend_command",
            "Witchat argv as a JSON list, with the binary path and --headless-mesh",
            required=False,
            active_when=("connection_type", "subprocess"),
        ),
        registration.NativeSetupField(
            "relay_prefix",
            "Relay prefix template (blank keeps the renderer attribution)",
            required=False,
        ),
    )
    return AdapterSpec(
        api_version=1,
        native_setup_fields=native_setup,
        sample_config=SymbolRef("medre.adapters.bitchat.sample", "sample_config"),
        stopped_state_declaration=SymbolRef(
            "medre.adapters.bitchat.stopped_declaration", "declaration"
        ),
        transport="bitchat",
        config=SymbolRef("medre.config.adapters.bitchat", "BitchatConfig"),
        runtime_config=SymbolRef(
            "medre.config.adapters.bitchat_runtime", "BitchatRuntimeConfig"
        ),
        adapter=SymbolRef("medre.adapters.bitchat.adapter", "BitchatAdapter"),
        fake_adapter=SymbolRef("medre.adapters.fakes.bitchat", "FakeBitchatAdapter"),
        renderer_factory=SymbolRef(
            "medre.adapters.bitchat.renderer", "build_bitchat_renderer"
        ),
        dependency_probe=None,
        distribution=None,
        import_names=(),
        sdk_import_roots=(),
        native_namespace_reader=SymbolRef(
            "medre.adapters.bitchat.event_shape", "bitchat_namespace"
        ),
        versioned_namespace_reader=SymbolRef(
            "medre.adapters.bitchat.event_shape", "bitchat_versioned_namespace"
        ),
        attribution_projector=SymbolRef(
            "medre.adapters.bitchat.attribution", "project_bitchat_attribution"
        ),
        native_detection_priority=10,
    )
