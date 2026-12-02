"""bitchat renderer for target-specific event rendering.

The :class:`BitchatRenderer` converts canonical events into
bitchat-ready content payloads (``{"text": ..., "channel": ...}``).

The renderer is initialised with a required mapping of adapter IDs to
:class:`~medre.config.adapters.bitchat.BitchatConfig` instances, exactly
like the family renderers. At render time the config for *target_adapter*
is resolved from this mapping — an unknown target raises :class:`KeyError`.

**Cross-transport sender attribution.** With the default (unset)
``relay_prefix`` the renderer composes the shared attribution prefix from
projected source data: foreign sources render
``[{origin_code}] {sender}/{origin_label}: `` — e.g. ``[MA]
SamLakes/MatrixRoom: `` — with the ``/{origin_label}`` segment omitted
when no origin label resolved. The origin code names the ORIGIN transport
(``MA`` Matrix, ``BC`` bitchat, ``TG`` Telegram, ``DS`` Discord, ``MC``
MeshCore, ``MT`` Meshtastic, ``LX`` LXMF, ``XM`` XMPP, ``SC`` SimpleX,
``CM`` Chatmail). Same-transport sources and sources with no projected
platform render the untagged ``{sender}: ``. An explicitly empty
``relay_prefix`` disables attribution entirely; any other string is a
strict custom template.

The backend carries public broadcast text only: one message, one
``send_public``. Fragmentation is the backend's job, so the renderer
truncates within the effective byte budget (the smaller of the rendering
context budget, the target config budget, and the backend's 32 KiB
public-body bound) instead of planning radio packets. Truncation is
reported in rendering metadata, never hidden.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Mapping

from medre.adapters.metadata import project_source_fields
from medre.core.events import CanonicalEvent, EventKind
from medre.core.events.attachments import attachment_descriptor_from_event_payload
from medre.core.events.text import select_message_body
from medre.core.rendering.attribution import (
    TRUNCATABLE_RELAY_LABELS,
    format_checked_relay_prefix,
    format_default_relay_prefix,
    resolve_relay_attribution,
)
from medre.core.rendering.renderer import RenderingContext, RenderingResult
from medre.core.rendering.text_helpers import truncate_text_bytes

from medre.adapters.bitchat.limits import PUBLIC_TEXT_BYTES
from medre.adapters.bitchat.protocol import fit_send_text

if TYPE_CHECKING:
    from medre.config.adapters.bitchat import BitchatConfig


class BitchatRenderer:
    """Renderer for bitchat transport targets.

    Produces content dicts with ``text`` and ``channel``.
    """

    name: str = "bitchat"
    """Platform name this renderer handles (used by the rendering pipeline
    when a platform registry is available)."""

    _PLATFORM: str = "bitchat"

    def __init__(
        self,
        *,
        configs: Mapping[str, "BitchatConfig"],
        source_attribution: dict[str, Any] | None = None,
    ) -> None:
        if not configs:
            raise ValueError(
                "BitchatRenderer requires at least one adapter config. "
                "Pass a non-empty configs mapping."
            )
        self._configs: dict[str, BitchatConfig] = dict(configs)
        self._source_attribution: dict[str, Any] = dict(source_attribution or {})

    def can_render(self, event: CanonicalEvent, ctx: RenderingContext) -> bool:
        """Return ``True`` for bitchat targets with a registered config."""
        return (
            ctx.target_platform == self._PLATFORM
            and ctx.target_adapter in self._configs
        )

    async def render(
        self,
        event: CanonicalEvent,
        ctx: RenderingContext,
    ) -> RenderingResult:
        """Render a canonical event into a bitchat content payload."""
        target_adapter = ctx.target_adapter
        try:
            adapter_config = self._configs[target_adapter]
        except KeyError:
            raise KeyError(
                f"No BitchatConfig registered for target_adapter "
                f"{target_adapter!r}. Known adapters: "
                f"{sorted(self._configs.keys())}"
            ) from None

        if (
            event.event_kind == EventKind.MESSAGE_FILE
            and ctx.delivery_strategy != "fallback_text"
        ):
            return self._render_file(event, ctx, adapter_config.channel)

        selected_max_text_bytes = (
            ctx.max_text_bytes
            if ctx.max_text_bytes is not None
            else adapter_config.max_text_bytes
        )
        max_text_bytes = max(
            0,
            min(
                selected_max_text_bytes,
                adapter_config.max_text_bytes,
                PUBLIC_TEXT_BYTES,
            ),
        )

        text = select_message_body(event.payload)

        is_fallback = ctx.delivery_strategy == "fallback_text"
        if is_fallback:
            from medre.core.rendering.relations import compose_relation_text

            if not text and event.event_kind == EventKind.MESSAGE_FILE:
                descriptor = attachment_descriptor_from_event_payload(event.payload)
                filename = descriptor.filename if descriptor is not None else None
                text = f"[Attachment: {filename}]" if filename else "[Attachment]"
            text = compose_relation_text(event, text)

        if not text:
            raise ValueError("Bitchat wire text requires a nonempty body")

        prefix_template = adapter_config.relay_prefix
        resolved_prefix_template = ""
        rendered_prefix = ""
        prefix_formatting_error: str | None = None
        prefix_vars_used: tuple[str, ...] = ()
        prefix_vars_missing: tuple[str, ...] = ()
        prefix_vars_unknown: tuple[str, ...] = ()

        if prefix_template != "":
            src_attr_cfg = self._source_attribution.get(event.source_adapter)
            native_data: dict[str, object] = {}
            if event.metadata and event.metadata.native:
                native_data = dict(event.metadata.native.data)

            platform_hint = (
                getattr(src_attr_cfg, "platform", None) if src_attr_cfg else None
            )
            projected = project_source_fields(
                native_data,
                source_adapter=event.source_adapter,
                source_transport_id=event.source_transport_id,
                platform_hint=platform_hint,
            )

            attr = resolve_relay_attribution(
                event,
                source_origin_label=ctx.source_origin_label,
                configured_origin_label=getattr(src_attr_cfg, "origin_label", None),
                source_attribution=ctx.source_attribution,
                projected_fields=projected,
            )
            if prefix_template is None:
                prefix_result = format_default_relay_prefix(
                    attr, target_platform=self._PLATFORM
                )
            else:
                prefix_result = format_checked_relay_prefix(
                    prefix_template, attr, truncatable=TRUNCATABLE_RELAY_LABELS
                )
            resolved_prefix_template = prefix_result.template_used
            rendered_prefix = prefix_result.rendered_prefix
            prefix_formatting_error = prefix_result.formatting_error
            prefix_vars_used = prefix_result.variables_used
            prefix_vars_missing = prefix_result.missing_variables
            prefix_vars_unknown = prefix_result.unknown_variables
            if prefix_formatting_error:
                raise ValueError(f"Invalid relay_prefix: {prefix_formatting_error}")
            text = rendered_prefix + text

        body, _, original_bytes, _ = truncate_text_bytes(text, max_text_bytes)
        truncated_text = fit_send_text(body)
        if len(truncated_text) <= len(rendered_prefix):
            raise ValueError("Bitchat wire budget leaves no room for the message body")
        was_truncated = truncated_text != text
        rendered_bytes = len(truncated_text.encode("utf-8"))

        content: dict[str, object] = {
            "text": truncated_text,
            "channel": adapter_config.channel,
        }

        metadata: dict[str, object] = {
            "renderer": self.name,
            "original_length": len(text),
            "rendered_length": len(truncated_text),
            "original_text_bytes": original_bytes,
            "rendered_text_bytes": rendered_bytes,
            "max_text_bytes": max_text_bytes,
            "truncated": was_truncated,
        }

        if resolved_prefix_template:
            metadata["relay_prefix_template"] = resolved_prefix_template
            metadata["relay_prefix_rendered"] = rendered_prefix
            metadata["relay_prefix_variables_used"] = prefix_vars_used
            metadata["relay_prefix_missing_variables"] = prefix_vars_missing
            metadata["relay_prefix_unknown_variables"] = prefix_vars_unknown
            metadata["relay_prefix_formatting_error"] = prefix_formatting_error

        return RenderingResult(
            event_id=event.event_id,
            target_adapter=target_adapter,
            target_channel=ctx.target_channel,
            payload=content,
            metadata=metadata,
            truncated=was_truncated,
            fallback_applied="strategy_fallback_text" if is_fallback else None,
        )

    def _render_file(
        self, event: CanonicalEvent, ctx: RenderingContext, channel: str
    ) -> RenderingResult:
        descriptor = attachment_descriptor_from_event_payload(event.payload)
        if descriptor is None or not descriptor.retained:
            reason = (
                descriptor.unavailable_reason
                if descriptor is not None
                else "not_retained"
            )
            raise ValueError(f"attachment_unavailable:{reason}")
        body = select_message_body(event.payload)
        if body and (
            body != descriptor.filename or event.payload.get("caption_present") is True
        ):
            raise ValueError("bitchat public files cannot carry an author caption")
        return RenderingResult(
            event_id=event.event_id,
            target_adapter=ctx.target_adapter,
            target_channel=ctx.target_channel,
            payload={
                "op": "send_public_file",
                "channel": channel,
                "content_ref": descriptor.content_ref,
                "size_bytes": descriptor.size_bytes,
                "filename": descriptor.filename,
                "mime_type": descriptor.mime_type or "application/octet-stream",
            },
            metadata={"renderer": self.name},
        )


def build_bitchat_renderer(
    *,
    runtime_configs: Mapping[str, Any],
    all_runtime_configs: Mapping[str, Mapping[str, Any]],
    source_attribution: Mapping[str, Any],
) -> BitchatRenderer | None:
    """Build the registered bitchat renderer for runtime assembly."""
    del all_runtime_configs
    from medre.config.adapters.bitchat import BitchatConfig

    configs: dict[str, BitchatConfig] = {}
    for rtc in runtime_configs.values():
        if not getattr(rtc, "enabled", False):
            continue
        adapter_id = rtc.adapter_id
        config = rtc.config or BitchatConfig(adapter_id=adapter_id)
        configs[adapter_id] = config
    if not configs:
        return None
    return BitchatRenderer(
        configs=configs,
        source_attribution=dict(source_attribution),
    )
