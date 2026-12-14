"""Backend lifetime and shutdown-honesty guarantees at the transport.

A commanded stop is the adapter's own action: its outcome — including a
missing ``goodbye`` radio-release confirmation — is reported at info
level and never reads as a fault. An exit the adapter did not command
keeps its warning. The spawned backend also cannot outlive MEDRE: every
POSIX child leads its own process group, so cleanup escalation can
terminate the whole group, and on Linux the backend additionally runs
under a parent-death exec wrapper (see ``test_bitchat_parent_death.py``).
"""

from __future__ import annotations

import asyncio
import logging
import signal
import sys

import pytest
from medre_bitchat_tests.helpers.async_utils import wait_until
from medre_bitchat_tests.helpers.backend_process import FakeBackendProcess

from medre.adapters.bitchat.transport import BitchatSubprocessTransport

_logger = logging.getLogger("test.lifetime")


def _records(caplog: pytest.LogCaptureFixture) -> list[tuple[int, str]]:
    return [(record.levelno, record.getMessage()) for record in caplog.records]


def _spawn_transport(argv: list[str]) -> BitchatSubprocessTransport:
    return BitchatSubprocessTransport(
        command=argv, logger=_logger, on_message=lambda event: None
    )


async def test_clean_stop_reaps_the_child_and_reports_no_warning(fake_backend, caplog):
    caplog.set_level(logging.INFO, logger="test.lifetime")
    transport = _spawn_transport(fake_backend.argv)
    await transport.start(startup_timeout=5.0)
    await transport.stop(shutdown_timeout=3.0)
    assert transport.returncode == 0
    assert not transport.running
    assert [
        message for level, message in _records(caplog) if level >= logging.WARNING
    ] == []


async def test_commanded_stop_without_goodbye_reports_info_not_warning(
    fake_backend_factory, caplog
):
    caplog.set_level(logging.INFO, logger="test.lifetime")
    # The backend ignores the shutdown command, so the commanded stop
    # ends without a goodbye radio-release confirmation.
    process = await FakeBackendProcess.spawn(ignore_shutdown=True)
    transport = _spawn_transport(process.argv)
    await transport.start(startup_timeout=3)
    try:
        await asyncio.wait_for(transport.stop(shutdown_timeout=1.0), timeout=4)
        assert transport.returncode is not None
        records = _records(caplog)
        assert [
            message
            for level, message in records
            if level >= logging.WARNING and "radio" in message.lower()
        ] == []
        assert any(
            level == logging.INFO and "radio-release confirmation" in message
            for level, message in records
        )
    finally:
        await process.aclose()


async def test_unexpected_exit_keeps_its_radio_release_warning(
    fake_backend_factory, caplog
):
    caplog.set_level(logging.INFO, logger="test.lifetime")
    process = await FakeBackendProcess.spawn(send_delay_ms=400)
    transport = _spawn_transport(process.argv)
    await transport.start(startup_timeout=5.0)
    assert transport._process is not None
    # The backend dies without the shutdown command and without a goodbye.
    transport._process.kill()
    await asyncio.wait_for(transport._process.wait(), timeout=3)
    await transport.stop(shutdown_timeout=3.0)
    await process.aclose()
    assert any(
        level >= logging.WARNING and "exited without the shutdown command" in message
        for level, message in _records(caplog)
    )


async def test_backend_dying_before_the_shutdown_write_keeps_the_warning(
    fake_backend, monkeypatch, caplog
):
    caplog.set_level(logging.INFO, logger="test.lifetime")
    transport = _spawn_transport(fake_backend.argv)
    await transport.start(startup_timeout=3)
    assert transport._process is not None and transport._process.stdin is not None

    def refused(data: bytes) -> None:
        raise ConnectionResetError(104, "Connection reset by peer")

    # The backend dies between the returncode check and the shutdown
    # write, so the command is never delivered and the exit is unexpected.
    monkeypatch.setattr(transport._process.stdin, "write", refused)
    try:
        await asyncio.wait_for(transport.stop(shutdown_timeout=1.0), timeout=4)
        assert transport.returncode is not None
        records = _records(caplog)
        assert any(
            level >= logging.WARNING
            and "exited without the shutdown command" in message
            for level, message in records
        )
        assert [
            (level, message)
            for level, message in records
            if level == logging.INFO and "radio-release confirmation" in message
        ] == []
    finally:
        process = transport._process
        if process is not None and process.returncode is None:
            process.kill()
            await asyncio.wait_for(process.wait(), timeout=3)


@pytest.mark.skipif(
    sys.platform == "win32", reason="process-group escalation is POSIX-only"
)
async def test_stop_escalates_to_a_group_sigterm_when_sigint_is_ignored(
    fake_backend_factory,
):
    process = await FakeBackendProcess.spawn(
        ignore_interrupt=True, ignore_shutdown=True
    )
    transport = _spawn_transport(process.argv)
    await transport.start(startup_timeout=3)
    try:
        await asyncio.wait_for(transport.stop(shutdown_timeout=1.0), timeout=4)
        assert not transport.running
        assert await wait_until(
            lambda: transport.returncode == -signal.SIGTERM, timeout=3.0
        )
    finally:
        await process.aclose()
