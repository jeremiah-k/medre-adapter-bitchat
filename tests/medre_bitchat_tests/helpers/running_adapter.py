"""Deterministic running-adapter helper: real adapter + its own fake backend.

The adapter spawns the bundled fake backend through its own transport
(the spawn path under test) and owns the child's stdout. Tests observe
behavior through the adapter surface only.
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from typing import Any, AsyncIterator

from medre_bitchat_tests.helpers.backend_process import backend_argv

from medre.adapters.bitchat.adapter import BitchatAdapter
from medre.config.adapters.bitchat import BitchatConfig


@asynccontextmanager
async def running_adapter(
    make_context: Any,
    *,
    adapter_id: str = "b1",
    backend: Any = None,
    **config_overrides: Any,
) -> AsyncIterator[BitchatAdapter]:
    """Start one real BitchatAdapter against its own fake backend.

    *backend* optionally selects deterministic fake-backend options
    (``send_state``, ``send_delay_ms``, ``echo_sends``, ``radio_unready``).
    The child is shut down through the contract on exit.
    """
    command = backend_argv(**(backend or {}))
    config = BitchatConfig(
        adapter_id=adapter_id,
        connection_type="subprocess",
        backend_command=command,
        **config_overrides,
    )
    adapter = BitchatAdapter(config)
    await adapter.start(make_context(adapter_id))
    try:
        yield adapter
    finally:
        await adapter.stop(timeout=5.0)
