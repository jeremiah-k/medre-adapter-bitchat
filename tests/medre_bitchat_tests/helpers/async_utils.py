"""Async testing utilities (family pattern).

Polling helpers that replace ad-hoc sleeps with deterministic
condition-based waiting.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Callable
from typing import Any


async def wait_until(
    condition: Callable[[], Any],
    timeout: float = 5.0,
    interval: float = 0.05,
) -> bool:
    """Poll *condition* until it returns truthy or *timeout* expires."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while True:
        result = condition()
        if asyncio.iscoroutine(result):
            try:
                async with asyncio.timeout_at(deadline):
                    result = await result
            except TimeoutError:
                return False
        if result:
            return True
        remaining = deadline - loop.time()
        if remaining <= 0:
            return False
        await asyncio.sleep(min(interval, remaining))


def _retrieve_task_result(task: asyncio.Future[Any]) -> None:
    """Retrieve a finished task's outcome so the loop logs no stray warning."""
    with contextlib.suppress(asyncio.CancelledError):
        task.exception()


async def bounded_cancel_and_reap(
    tasks: tuple[asyncio.Task[Any], ...],
    *,
    timeout: float = 0.2,
) -> list[asyncio.Task[Any]]:
    """Best-effort cancellation cleanup that can never turn a failure into a hang."""
    if not tasks:
        return []
    done, active = await asyncio.wait(tasks, timeout=0)
    if done:
        await asyncio.gather(*done, return_exceptions=True)
    for task in active:
        task.cancel()
    if not active:
        return []

    settled, pending = await asyncio.wait(active, timeout=timeout)
    if settled:
        await asyncio.gather(*settled, return_exceptions=True)
    for task in pending:
        task.add_done_callback(_retrieve_task_result)
    return list(pending)
