"""Fixtures owned by this adapter test suite.

Every default-tier test runs the real adapter against the bundled
deterministic fake backend subprocess (SDK-free, no Bluetooth); only the
``bitchat_real`` marker tier spawns the pinned Witchat binary.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timezone
from typing import Any, AsyncGenerator, Callable, Literal

import pytest
from medre_bitchat_tests.helpers.async_utils import wait_until  # noqa: F401
from medre_bitchat_tests.helpers.backend_process import FakeBackendProcess


@pytest.fixture
async def fake_backend() -> AsyncGenerator[FakeBackendProcess, None]:
    """One bundled fake backend subprocess, shut down cleanly."""
    process = await FakeBackendProcess.spawn()
    try:
        yield process
    finally:
        await process.aclose()


@pytest.fixture
def fake_backend_factory() -> Callable[..., Any]:
    """Async factory for fake backends with explicit deterministic options."""

    async def _spawn(**options: Any) -> FakeBackendProcess:
        return await FakeBackendProcess.spawn(**options)

    return _spawn


class _InboundCollector:
    """Callable that collects published inbound events into a list."""

    def __init__(self) -> None:
        self.events: list[Any] = []

    async def __call__(self, event: Any) -> None:
        self.events.append(event)


@pytest.fixture
def inbound_collector() -> _InboundCollector:
    """Callable that records every event passed to publish_inbound."""
    return _InboundCollector()


class _FeedbackCollector:
    """Callable that records every DeliveryFeedback reported to core."""

    def __init__(self) -> None:
        self.feedback: list[Any] = []
        self.result: Literal["committed", "rejected", "unconfirmed"] | None = (
            "committed"
        )

    async def __call__(
        self, feedback: Any
    ) -> Literal["committed", "rejected", "unconfirmed"] | None:
        self.feedback.append(feedback)
        return self.result


@pytest.fixture
def feedback_collector() -> _FeedbackCollector:
    """Callable that records every report_delivery_feedback call."""
    return _FeedbackCollector()


@pytest.fixture
def make_adapter_context(
    inbound_collector: _InboundCollector, feedback_collector: _FeedbackCollector
):
    """Factory that creates an AdapterContext wired to the collectors."""

    def _make(adapter_id: str = "test_adapter") -> Any:
        from medre.core.contracts.adapter import AdapterContext

        return AdapterContext(
            adapter_id=adapter_id,
            publish_inbound=inbound_collector,
            logger=logging.getLogger(f"test.{adapter_id}"),
            clock=lambda: datetime.now(timezone.utc),
            shutdown_event=asyncio.Event(),
            report_delivery_feedback=feedback_collector,
        )

    return _make
