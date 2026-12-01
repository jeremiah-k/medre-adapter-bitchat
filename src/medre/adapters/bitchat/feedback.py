"""Retain exact-attempt terminal evidence in the adapter's MEDRE checkpoint."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING

import msgspec
from medre.core.contracts import delivery
from medre.core.contracts.delivery import (
    DeferredHandoffCompleted,
    DeferredHandoffFailed,
)

if TYPE_CHECKING:
    from medre.core.contracts.adapter import AdapterContext
    from medre.core.events.delivery import DeliveryAttemptProvenance

TerminalFeedback = DeferredHandoffCompleted | DeferredHandoffFailed
_STREAM = "bitchat-terminal-feedback"
_VERSION = "1"
_CAPACITY = 64
_RETRY_SECONDS = 2.0
_LEGACY_FEEDBACK = not hasattr(delivery, "DeliveryFeedbackResult")


class _Snapshot(msgspec.Struct):
    pending: list[TerminalFeedback]


class TerminalFeedbackJournal:
    """One bounded checkpoint owner for an adapter instance."""

    def __init__(
        self,
        ctx: AdapterContext,
        report: Callable[[TerminalFeedback], Awaitable[str | None]],
    ) -> None:
        self._ctx = ctx
        self._report = report
        self._pending: dict[str, TerminalFeedback] = {}
        self._reserved: dict[str, object] = {}
        self._reporting: set[str] = set()
        self._flush_lock = asyncio.Lock()
        self._retry_task: asyncio.Task[None] | None = None
        self._closed = False
        self._close_task: asyncio.Task[None] | None = None
        self._dirty = False

    async def load(self) -> None:
        loader = self._ctx.load_checkpoint
        assert loader is not None
        saved = await loader(_STREAM)
        if saved is None:
            return
        if saved.cursor != _VERSION:
            raise ValueError("unsupported Bitchat terminal feedback checkpoint version")
        records = msgspec.json.decode(saved.metadata_json, type=_Snapshot).pending
        pending = {record.attempt_provenance.outbox_id: record for record in records}
        if (
            len(records) > _CAPACITY
            or len(pending) != len(records)
            or any(
                record.attempt_provenance.target_adapter != self._ctx.adapter_id
                for record in records
            )
        ):
            raise ValueError("invalid Bitchat terminal feedback checkpoint")
        self._pending = pending

    def reserve(self, attempt: DeliveryAttemptProvenance) -> object | None:
        key = attempt.outbox_id
        if (
            self._closed
            or key in self._pending
            or key in self._reserved
            or len(self._pending) + len(self._reserved) >= _CAPACITY
        ):
            return None
        reservation = object()
        self._reserved[key] = reservation
        return reservation

    def release(self, attempt: DeliveryAttemptProvenance, reservation: object) -> None:
        key = attempt.outbox_id
        if self._reserved.get(key) is reservation:
            del self._reserved[key]

    def stage(self, feedback: TerminalFeedback) -> None:
        key = feedback.attempt_provenance.outbox_id
        del self._reserved[key]
        self._pending[key] = feedback
        self._dirty = True
        self._start_retry()

    async def flush(self, only: TerminalFeedback | None = None) -> None:
        try:
            await self._write_and_report(only)
        except Exception as exc:
            self._ctx.logger.warning(
                "Bitchat terminal feedback checkpoint write failed (%s)",
                type(exc).__name__,
            )
        finally:
            self._start_retry()

    async def _write_and_report(self, only: TerminalFeedback | None) -> None:
        async with self._flush_lock:
            batch = dict(self._pending)
            await self._write(batch)
            claimed = {
                key: feedback
                for key, feedback in batch.items()
                if self._pending.get(key) is feedback
                and key not in self._reporting
                and (only is None or feedback is only)
            }
            self._reporting.update(claimed)

        # A slow sink cannot hold up checkpoint writes for another send.
        try:
            for key, feedback in claimed.items():
                try:
                    async with asyncio.timeout(1.0):
                        result = await self._report(feedback)
                except TimeoutError:
                    continue
                if result in ("committed", "rejected") or (
                    result is None and _LEGACY_FEEDBACK
                ):
                    del self._pending[key]
                    self._dirty = True
        finally:
            self._reporting.difference_update(claimed)
        async with self._flush_lock:
            await self._write(dict(self._pending))

    async def _write(self, batch: dict[str, TerminalFeedback]) -> None:
        if not self._dirty:
            return
        commit = self._ctx.commit_checkpoint
        assert commit is not None
        self._dirty = False
        try:
            await commit(
                _STREAM,
                _VERSION,
                msgspec.json.encode(_Snapshot(list(batch.values()))).decode("utf-8"),
            )
        except BaseException:
            self._dirty = True
            raise

    def _start_retry(self) -> None:
        if self._closed or not (self._pending or self._dirty) or self._retry_task:
            return
        self._retry_task = asyncio.create_task(
            self._retry(), name="bitchat-terminal-feedback"
        )

    async def _retry(self) -> None:
        try:
            while not self._closed and (self._pending or self._dirty):
                await asyncio.sleep(_RETRY_SECONDS)
                await self.flush()
        finally:
            self._retry_task = None

    async def close(self, timeout: float = 1.0) -> bool:
        """Stop retries and checkpoint remaining evidence, without calling the sink.

        A timed-out checkpoint remains owned by this journal. The caller must
        retain it and retry closure before replacing it with a new lifecycle.
        """
        self._closed = True
        if self._close_task is None or self._close_task.done():
            self._close_task = asyncio.create_task(self._checkpoint_on_close())
        task = self._close_task
        done, _ = await asyncio.wait({task}, timeout=max(0.0, timeout))
        if not done:
            return False
        return not self._dirty and not self._reserved and not self._reporting

    async def _checkpoint_on_close(self) -> None:
        task = self._retry_task
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        try:
            async with self._flush_lock:
                await self._write(dict(self._pending))
        except Exception as exc:
            self._ctx.logger.warning(
                "Bitchat terminal feedback shutdown checkpoint failed (%s)",
                type(exc).__name__,
            )
