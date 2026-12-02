"""Cross-transport sender attribution in the bitchat renderer.

The default (unset) ``relay_prefix`` composes
``[{origin_code}] {sender}/{origin_label}: `` from projected source data,
with the ``/{origin_label}`` segment omitted when no label resolved. The
origin code names the ORIGIN transport. Same-transport and unknown-origin
sources render the untagged sender; an explicit empty ``relay_prefix``
disables attribution; any other string is a strict custom template.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timezone
from typing import Any

import pytest
from medre.core.events import CanonicalEvent, EventMetadata, NativeMetadata
from medre.core.rendering.renderer import RenderingContext

from medre.adapters.bitchat.limits import PUBLIC_TEXT_BYTES
from medre.adapters.bitchat.renderer import BitchatRenderer
from medre.config.adapters.bitchat import BitchatConfig

TARGET = "bc-node"
CHANNEL = "#mesh"


def message(
    native: dict[str, object] | None = None,
    sender: str = "@sam:example.org",
    text: str = "Hello from Matrix",
) -> CanonicalEvent:
    metadata = (
        EventMetadata(native=NativeMetadata(data=native)) if native else EventMetadata()
    )
    return CanonicalEvent(
        event_id="attribution-proof",
        event_kind="message.created",
        schema_version=1,
        timestamp=datetime.now(timezone.utc),
        source_adapter="source",
        source_transport_id=sender,
        source_channel_id="!room:example.org",
        parent_event_id=None,
        lineage=(),
        relations=(),
        payload={"body": text},
        metadata=metadata,
    )


def project(**fields: Any):
    def _project(*a: Any, **kw: Any) -> dict[str, str | None]:
        return {"source_sender_label": "Sam Lakes", **fields}

    return _project


@pytest.fixture
def renderer(monkeypatch):
    monkeypatch.setattr(
        "medre.adapters.bitchat.renderer.project_source_fields",
        project(source_platform="matrix"),
    )
    return BitchatRenderer(configs={TARGET: BitchatConfig(adapter_id=TARGET)})


async def render(renderer, event=None, **ctx_overrides):
    return await renderer.render(
        event if event is not None else message(),
        RenderingContext(
            target_adapter=TARGET,
            target_platform="bitchat",
            delivery_strategy="direct",
            **ctx_overrides,
        ),
    )


async def test_matrix_source_renders_origin_code_with_label(renderer):
    result = await render(renderer, source_origin_label="MatrixRoom")
    assert result.payload["text"] == "[MA] Sam Lakes/MatrixRoom: Hello from Matrix"
    assert result.metadata["relay_prefix_rendered"] == "[MA] Sam Lakes/MatrixRoom: "
    assert result.metadata["relay_prefix_template"] == "[MA] {sender}/{origin_label}: "


async def test_matrix_source_without_label_omits_the_label_segment(renderer):
    result = await render(renderer)
    assert result.payload["text"] == "[MA] Sam Lakes: Hello from Matrix"
    assert result.metadata["relay_prefix_template"] == "[MA] {sender}: "


async def test_simplex_chat_source_uses_sc_origin_code(renderer, monkeypatch):
    monkeypatch.setattr(
        "medre.adapters.bitchat.renderer.project_source_fields",
        project(source_platform="simplexchat", source_sender_label="River"),
    )
    result = await render(renderer, source_origin_label="SimpleX Group")
    assert result.payload["text"] == "[SC] River/SimpleX Group: Hello from Matrix"


async def test_bitchat_source_renders_untagged(renderer, monkeypatch):
    monkeypatch.setattr(
        "medre.adapters.bitchat.renderer.project_source_fields",
        project(source_platform="bitchat", source_sender_label="River"),
    )
    result = await render(renderer, source_origin_label="AptMesh")
    assert result.payload["text"] == "River: Hello from Matrix"


async def test_unknown_origin_renders_the_bare_sender(renderer, monkeypatch):
    monkeypatch.setattr(
        "medre.adapters.bitchat.renderer.project_source_fields",
        project(source_platform=None, source_sender_label="River"),
    )
    result = await render(renderer, source_origin_label="AptMesh")
    assert result.payload["text"] == "River: Hello from Matrix"


async def test_empty_prefix_disables_attribution(renderer):
    renderer._configs[TARGET] = replace(renderer._configs[TARGET], relay_prefix="")
    result = await render(renderer, source_origin_label="MatrixRoom")
    assert result.payload["text"] == "Hello from Matrix"
    assert not any(key.startswith("relay_prefix_") for key in result.metadata)


async def test_custom_template_is_strict(renderer):
    renderer._configs[TARGET] = replace(
        renderer._configs[TARGET], relay_prefix="{sender5}: "
    )
    result = await render(renderer, source_origin_label="MatrixRoom")
    assert result.payload["text"] == "Sam L: Hello from Matrix"


async def test_custom_template_rejects_unknown_placeholders(renderer):
    renderer._configs[TARGET] = replace(
        renderer._configs[TARGET], relay_prefix="{unsupported}: "
    )
    with pytest.raises(ValueError, match="Invalid relay_prefix"):
        await render(renderer)


async def test_prefix_counts_against_the_byte_budget(renderer):
    renderer._configs[TARGET] = replace(renderer._configs[TARGET], max_text_bytes=30)
    result = await render(renderer, source_origin_label="MatrixRoom")
    text = result.payload["text"]
    assert text.startswith("[MA] Sam Lakes/MatrixRoom: ")
    assert len(text.encode("utf-8")) <= 30
    assert result.metadata["truncated"]
    assert result.metadata["max_text_bytes"] == 30


async def test_backend_bound_stays_non_binding(renderer):
    renderer._configs[TARGET] = replace(
        renderer._configs[TARGET], max_text_bytes=PUBLIC_TEXT_BYTES
    )
    result = await render(renderer, source_origin_label="MatrixRoom")
    assert result.metadata["max_text_bytes"] == PUBLIC_TEXT_BYTES
    assert not result.metadata["truncated"]


async def test_unusable_sender_leaves_no_prefix_metadata(renderer, monkeypatch):
    from medre.core.rendering.attribution import RelayAttribution

    monkeypatch.setattr(
        "medre.adapters.bitchat.renderer.resolve_relay_attribution",
        lambda *args, **kwargs: RelayAttribution(
            source_platform="matrix",
            source_sender_label="\x07",
            source_sender_short_label="   ",
        ),
    )
    result = await render(renderer)
    assert result.payload["text"] == "Hello from Matrix"
    assert not any(key.startswith("relay_prefix_") for key in result.metadata)


async def test_empty_message_cannot_become_attribution_only(renderer):
    with pytest.raises(ValueError, match="requires a nonempty body"):
        await render(renderer, message(text=""))


async def test_utf8_budget_cannot_leave_only_attribution(renderer):
    with pytest.raises(ValueError, match="no room for the message body"):
        await render(
            renderer,
            message(text="🌍"),
            max_text_bytes=len("[MA] Sam Lakes: ") + 1,
        )


async def test_json_frame_budget_cannot_leave_only_attribution(renderer):
    renderer._configs[TARGET] = replace(
        renderer._configs[TARGET], relay_prefix="\x01" * (PUBLIC_TEXT_BYTES // 2)
    )
    with pytest.raises(ValueError, match="no room for the message body"):
        await render(renderer, message(text="body"))
