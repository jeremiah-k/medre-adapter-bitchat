"""Adapter-owned runtime configuration wrapper for bitchat."""

from dataclasses import dataclass
from typing import Any, Self

from medre.config.model import GenericAdapterRuntimeConfig

from medre.config.adapters.bitchat import BitchatConfig


@dataclass(frozen=True)
class BitchatRuntimeConfig(GenericAdapterRuntimeConfig):
    """Validated runtime configuration for one bitchat instance."""

    config: BitchatConfig | None = None

    @classmethod
    def from_dict(cls, instance_name: str, data: dict[str, Any]) -> Self:
        return cls.from_transport_dict(
            instance_name, data, transport="bitchat", config_cls=BitchatConfig
        )
