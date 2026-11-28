"""Supplementary tier: the pinned Witchat headless backend binary.

These tests spawn the REAL backend binary from the pinned Witchat
checkout and are excluded from every default run (``bitchat_real`` in the
pytest addopts). They are supplementary evidence, never required for
green:

- The binary location comes from ``BITCHAT_BACKEND_BIN`` (default: the
  documented build path in ``docs/BACKEND.md``).
- A radio-idle check runs first: if the single-instance lock is held or
  the controller stays busy (``ready=false`` past the warm-up poll) the
  tests skip cleanly.
- The binary being absent skips cleanly.
- No send is attempted unless the radio reports ready: a real radio is
  never driven by a default test run.

Run explicitly:

    uv run --project ../medre --no-sync medre dev test \
        --editable bitchat=. bitchat -- -m bitchat_real -v
"""

from __future__ import annotations

import asyncio
import logging
import os
import time
from pathlib import Path

import pytest

from medre.adapters.bitchat.errors import BitchatConnectionError
from medre.adapters.bitchat.limits import DEFAULT_SUBPROCESS_BACKEND_COMMAND
from medre.adapters.bitchat.transport import BitchatSubprocessTransport

pytestmark = pytest.mark.bitchat_real

_logger = logging.getLogger("test.bitchat_real")

# Seconds the radio-idle check polls the backend's live snapshot before
# treating a not-ready radio as a busy controller. The first snapshot
# after hello can still show the BLE scan warming up, most often when
# this fixture starts moments after another backend released the
# controller.
RADIO_WARMUP_BUDGET = 10.0


def _backend_binary() -> Path:
    override = os.environ.get("BITCHAT_BACKEND_BIN")
    if override:
        return Path(override)
    return Path(DEFAULT_SUBPROCESS_BACKEND_COMMAND[0])


@pytest.fixture
def backend_command() -> list[str] | None:
    """The real backend argv, or ``None`` when the binary is absent."""
    binary = _backend_binary()
    if not binary.exists():
        pytest.skip(
            f"pinned Witchat backend binary not found at {binary}; "
            "see docs/BACKEND.md"
        )
    argv = [str(binary), *DEFAULT_SUBPROCESS_BACKEND_COMMAND[1:]]
    if os.environ.get("BITCHAT_BACKEND_EXTRA_ARGS"):
        argv += os.environ["BITCHAT_BACKEND_EXTRA_ARGS"].split()
    return argv


async def _force_stop(transport: BitchatSubprocessTransport) -> None:
    try:
        await transport.stop(shutdown_timeout=5.0)
    except Exception:
        pass


@pytest.fixture
async def radio_idle_transport(backend_command):
    """One started real backend transport, skipped when the lock is busy.

    The radio-idle check: the backend's ``radio_state`` distinguishes a
    working idle radio (``ready=true``) from a controller or registration
    failure (``ready=false`` with a reason). Registration failures from a
    busy controller skip the tier cleanly — real-radio work is never
    required from a test run.
    """
    assert backend_command is not None
    transport = BitchatSubprocessTransport(
        command=backend_command,
        logger=_logger,
        on_message=lambda event: None,
    )
    try:
        await transport.start(startup_timeout=10.0)
    except BitchatConnectionError as exc:
        await _force_stop(transport)
        if not exc.transient:
            raise
        pytest.skip(
            f"real backend did not start cleanly: {exc}; the Witchat "
            "single-instance lock may be held by another witchat copy on "
            "this host — stop that copy first"
        )
    try:
        state = transport.radio_state
        deadline = time.monotonic() + RADIO_WARMUP_BUDGET
        while (state is None or not state.ready) and time.monotonic() < deadline:
            await asyncio.sleep(0.25)
            state = transport.radio_state
        if state is None or not state.ready:
            reason = state.reason if state is not None else "no radio_state"
            await _force_stop(transport)
            pytest.skip(
                f"real radio is not idle (ready=false, reason={reason!r}); "
                "controller busy or absent — skipping the supplementary tier"
            )
        yield transport
    finally:
        await _force_stop(transport)


async def test_real_backend_radio_idle(radio_idle_transport):
    """The pinned binary starts, reports an idle radio, and shuts down
    cleanly through the contract with radio_released."""
    transport = radio_idle_transport
    hello = transport.hello
    assert hello is not None
    assert hello.protocol == 1
    assert hello.peer_id
    state = transport.radio_state
    assert state is not None
    assert state.ready is True
    await transport.stop(shutdown_timeout=8.0)
    assert transport.goodbye is not None
    assert transport.goodbye.radio_released is True


async def test_real_backend_send_when_radio_ready(radio_idle_transport):
    """A send reaches a terminal result on the real radio.

    Only the terminal FACT is asserted: sent_local requires a peer; a
    no_link on an otherwise idle radio is an honest result, not a
    failure. No text content is asserted on the mesh.
    """
    transport = radio_idle_transport
    request_id = await transport.send_public("medre bitchat adapter probe")
    result = await asyncio.wait_for(
        transport.wait_send(request_id, timeout=15.0), timeout=20.0
    )
    assert result.state in ("sent_local", "no_link", "no_radio", "uncertain")
    if result.state == "sent_local":
        assert result.key is not None
        assert result.key.startswith("bitchat.pub.v1:")
        _logger.info(
            "real-backend send completed local handoff on links %s", result.links
        )
    else:
        _logger.info(
            "real-backend send terminal state %s (honest, no peer)", result.state
        )
