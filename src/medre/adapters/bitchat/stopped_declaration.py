"""bitchat declaration: backend subprocess state, no local adapter files.

Layout contract read from this distribution: the adapter keeps no local
files; its dedup identity is an in-memory LRU of backend-supplied stable
keys, and the node identity and radio state live inside the backend
subprocess (the Witchat headless profile folder belongs to the backend,
never to this adapter). Truthful coverage means saying so, not inventing
files to capture. This module follows the seam contract in
``medre.maintenance.stopped_declare``.
"""

from __future__ import annotations

from medre.maintenance.stopped_declare import (
    LocalExclusion,
    ProviderCoverage,
    StoppedStateDeclaration,
    declared,
)

_NOTES = (
    "node identity, radio state, and the headless profile folder live "
    "inside the backend subprocess and are outside any adapter file capture",
    "radio ownership cannot be proven from files; verify the configured "
    "backend command and that the Bluetooth controller's headless node is "
    "not shared with an interactive Witchat instance",
)


class BitchatStoppedState:
    """Provider-owned declaration of one configured backend connection."""

    provider = "bitchat"

    def coverage(self, config: object, *, adapter_id: str) -> ProviderCoverage:
        """Declare the honest subprocess-attached representation."""
        if getattr(config, "connection_type", "") == "fake":
            return declared(
                provider=self.provider,
                adapter_id=adapter_id,
                files=(),
                state_class="stateless_local",
                notes=("fake connectivity journals in memory only",),
            )
        return declared(
            provider=self.provider,
            adapter_id=adapter_id,
            files=(),
            state_class="device_attached",
            notes=_NOTES,
        )

    def local_exclusion(self, config: object, *, adapter_id: str) -> LocalExclusion:
        """Report that backend ownership cannot be established from files."""
        del adapter_id
        if getattr(config, "connection_type", "") == "fake":
            return LocalExclusion(
                self.provider,
                note="no local ownership primitive exists; the fake backend "
                "holds no shared state to exclude",
            )
        return LocalExclusion(
            self.provider,
            note="no local ownership primitive exists; verify the configured "
            "backend subprocess and exclusive radio use",
        )


def declaration() -> StoppedStateDeclaration:
    """Return the provider-owned declaration for stopped-state planning."""
    return BitchatStoppedState()
