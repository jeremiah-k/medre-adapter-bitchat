"""Ownership of terminal evidence across checkpoint and feedback failures."""

import asyncio
from dataclasses import replace
from unittest.mock import AsyncMock

from medre.core.contracts.delivery import DeferredHandoffFailed
from medre.core.events.delivery import DeliveryAttemptProvenance
from medre_bitchat_tests.helpers.async_utils import wait_until

from medre.adapters.bitchat import feedback as feedback_module
from medre.adapters.bitchat.feedback import TerminalFeedbackJournal


def _refused() -> DeferredHandoffFailed:
    return DeferredHandoffFailed(
        attempt_provenance=DeliveryAttemptProvenance(
            "event", "plan", "b1", "#mesh", "outbox", 1, "live"
        ),
        outcome="permanent_failed",
    )


async def test_checkpoint_failure_retries_before_reporting(
    monkeypatch, make_adapter_context
):
    monkeypatch.setattr(feedback_module, "_RETRY_SECONDS", 0.01)
    ctx = make_adapter_context("b1")
    report = AsyncMock(return_value="committed")
    ctx.commit_checkpoint = AsyncMock(side_effect=[RuntimeError("busy"), None, None])
    journal = TerminalFeedbackJournal(ctx, report)
    feedback = _refused()
    assert journal.reserve(feedback.attempt_provenance)
    journal.stage(feedback)
    try:
        await journal.flush(feedback)
        report.assert_not_awaited()
        await wait_until(lambda: ctx.commit_checkpoint.await_count == 3)
        report.assert_awaited_once_with(feedback)
        assert (
            '"outbox_id":"outbox"' in ctx.commit_checkpoint.await_args_list[1].args[2]
        )
        assert ctx.commit_checkpoint.await_args_list[2].args[2] == '{"pending":[]}'
    finally:
        await journal.close()


async def test_released_reservation_cannot_clear_a_successor(make_adapter_context):
    ctx = make_adapter_context("b1")
    ctx.commit_checkpoint = AsyncMock()
    journal = TerminalFeedbackJournal(ctx, AsyncMock(return_value="committed"))
    feedback = _refused()
    attempt = feedback.attempt_provenance
    successor = replace(attempt, attempt_number=2)
    reservation = journal.reserve(attempt)
    assert reservation is not None
    try:
        journal.stage(feedback)
        assert journal.reserve(successor) is None
        await journal.flush(feedback)
        assert journal.reserve(successor) is not None
        journal.release(attempt, reservation)
        assert journal.reserve(successor) is None
    finally:
        await journal.close()


async def test_stalled_feedback_does_not_delay_another_checkpoint(make_adapter_context):
    ctx = make_adapter_context("b1")
    ctx.commit_checkpoint = AsyncMock()
    entered = asyncio.Event()
    release = asyncio.Event()
    first = _refused()
    second = DeferredHandoffFailed(
        attempt_provenance=replace(first.attempt_provenance, outbox_id="second"),
        outcome="permanent_failed",
    )

    async def report(feedback):
        if feedback is first:
            entered.set()
            await release.wait()
        return "committed"

    journal = TerminalFeedbackJournal(ctx, report)
    assert journal.reserve(first.attempt_provenance)
    journal.stage(first)
    first_flush = asyncio.create_task(journal.flush(first))
    try:
        await asyncio.wait_for(entered.wait(), 0.5)
        assert journal.reserve(second.attempt_provenance)
        journal.stage(second)
        await asyncio.wait_for(journal.flush(second), 0.5)
        assert not first_flush.done()
        assert (
            '"outbox_id":"second"' in ctx.commit_checkpoint.await_args_list[1].args[2]
        )
        assert (
            '"outbox_id":"second"'
            not in ctx.commit_checkpoint.await_args_list[2].args[2]
        )
    finally:
        release.set()
        await first_flush
        await journal.close()


async def test_close_retries_checkpoint_without_reporting(make_adapter_context):
    ctx = make_adapter_context("b1")
    ctx.commit_checkpoint = AsyncMock(side_effect=[RuntimeError("busy"), None])
    report = AsyncMock(return_value="committed")
    journal = TerminalFeedbackJournal(ctx, report)
    feedback = _refused()
    assert journal.reserve(feedback.attempt_provenance)
    journal.stage(feedback)
    assert not await journal.close()
    assert await journal.close()
    report.assert_not_awaited()
    assert '"outbox_id":"outbox"' in ctx.commit_checkpoint.await_args.args[2]


async def test_close_timeout_retains_checkpoint_owner(make_adapter_context):
    ctx = make_adapter_context("b1")
    entered = asyncio.Event()
    release = asyncio.Event()

    async def commit(*args):
        entered.set()
        await release.wait()

    ctx.commit_checkpoint = commit
    journal = TerminalFeedbackJournal(ctx, AsyncMock())
    feedback = _refused()
    assert journal.reserve(feedback.attempt_provenance)
    journal.stage(feedback)
    try:
        assert not await journal.close(timeout=0.0)
        await asyncio.wait_for(entered.wait(), 1.0)
        assert not await journal.close(timeout=0.0)
    finally:
        release.set()
        assert await journal.close()
