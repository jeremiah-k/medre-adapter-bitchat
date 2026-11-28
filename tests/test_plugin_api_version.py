"""Provider declares the exact SDK-free registration contract."""

from medre.adapter_spec import ADAPTER_API_VERSION

from medre.adapters.bitchat.plugin import adapter_spec


def test_provider_declares_current_api_version():
    spec = adapter_spec()
    assert type(spec.api_version) is int
    assert spec.api_version == ADAPTER_API_VERSION


def test_provider_declares_no_python_sdk():
    """The backend is a subprocess binary; no Python SDK exists to select."""
    spec = adapter_spec()
    assert spec.distribution is None
    assert spec.import_names == ()
    assert spec.sdk_import_roots == ()
    assert spec.dependency_probe is None
    assert spec.has_python_sdk is False
