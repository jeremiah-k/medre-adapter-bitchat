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
import contextlib
import logging
import os
import pathlib
import signal
import sys
from collections.abc import Iterator

import pytest
from medre_bitchat_tests.helpers.async_utils import wait_until
from medre_bitchat_tests.helpers.backend_process import FakeBackendProcess

from medre.adapters.bitchat import backend_launcher
from medre.adapters.bitchat.errors import BitchatConnectionError
from medre.adapters.bitchat.transport import BitchatSubprocessTransport

_logger = logging.getLogger("test.lifetime")

# The wrapper's own refusal text (backend_launcher.py): a wrapper whose
# prctl is blocked — hardened-container seccomp — prints exactly this
# and exits 1.
_WRAPPER_REFUSAL = "bitchat backend wrapper cannot arm PR_SET_PDEATHSIG"

_REFUSING_BACKEND = [
    sys.executable,
    "-I",
    "-c",
    "import sys\n" f"print({_WRAPPER_REFUSAL!r}, file=sys.stderr)\n" "sys.exit(1)\n",
]

requires_wrapper_platform = pytest.mark.skipif(
    not backend_launcher.spawns_parent_death_wrapper(),
    reason="stderr inheritance matters only where the wrapper wraps the spawn",
)


@contextlib.contextmanager
def _captured_inherited_stderr(tmp_path: pathlib.Path) -> Iterator[pathlib.Path]:
    """Point the real stderr fd at a file for the duration of the block.

    A child that inherits stderr (``stderr=None`` in the spawn) writes
    to whatever fd 2 holds at its exec time, so the wrapper's refusal
    reason lands in this file.
    """
    capture_path = tmp_path / "inherited-stderr.log"
    sys.stderr.flush()
    saved = os.dup(2)
    try:
        with open(capture_path, "wb") as capture:
            os.dup2(capture.fileno(), 2)
            try:
                yield capture_path
            finally:
                sys.stderr.flush()
                os.dup2(saved, 2)
    finally:
        os.close(saved)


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


async def test_start_failure_reports_the_observed_exit_status():
    # A wrapper refusal and an ordinary early crash are indistinguishable
    # by exit code (both a bare 1), so the failure stays transient — but
    # the message now carries the observed status instead of nothing.
    exit_seven = [sys.executable, "-I", "-c", "import sys\nsys.exit(7)\n"]
    transport = _spawn_transport(exit_seven)
    with pytest.raises(BitchatConnectionError) as raised:
        await transport.start(startup_timeout=5.0)
    assert "backend exited before hello" in str(raised.value)
    assert "(exit=7)" in str(raised.value)
    assert transport.returncode == 7


@requires_wrapper_platform
async def test_wrapper_refusal_reason_survives_the_spawn(tmp_path, monkeypatch):
    # Where the parent-death wrapper wraps the spawn, the child inherits
    # MEDRE's stderr, so a wrapper refusal — prctl blocked by
    # hardened-container seccomp — states its reason instead of exiting
    # invisibly into an endless transient retry.
    spawn_argv = backend_launcher.spawn_argv
    monkeypatch.setattr(
        backend_launcher,
        "spawn_argv",
        lambda command, parent_pid: spawn_argv(command, parent_pid=0),
    )
    transport = _spawn_transport(_REFUSING_BACKEND)
    with _captured_inherited_stderr(tmp_path) as capture_path:
        with pytest.raises(BitchatConnectionError):
            await transport.start(startup_timeout=5.0)
    assert "parent died before the death signal was armed" in capture_path.read_text(
        encoding="utf-8"
    )
    assert transport.returncode == 1


async def test_unwrapped_platform_still_discards_backend_stderr(
    monkeypatch,
    tmp_path,
):
    # Where no wrapper wraps the spawn (macOS, Windows), the backend's
    # console stderr stays deliberately discarded: inheritance widens
    # only as far as the wrapper path.
    monkeypatch.setattr(
        backend_launcher,
        "spawns_parent_death_wrapper",
        lambda platform=sys.platform: False,
    )
    transport = _spawn_transport(_REFUSING_BACKEND)
    with _captured_inherited_stderr(tmp_path) as capture_path:
        with pytest.raises(BitchatConnectionError):
            await transport.start(startup_timeout=5.0)
    assert _WRAPPER_REFUSAL not in capture_path.read_text(encoding="utf-8")


@requires_wrapper_platform
async def test_wrapped_backend_console_still_discarded(tmp_path):
    transport = _spawn_transport(_REFUSING_BACKEND)
    with _captured_inherited_stderr(tmp_path) as capture_path:
        with pytest.raises(BitchatConnectionError):
            await transport.start(startup_timeout=5.0)
    assert _WRAPPER_REFUSAL not in capture_path.read_text(encoding="utf-8")
    assert transport.returncode == 1


@requires_wrapper_platform
async def test_wrapper_exec_failure_reports_errno_without_command(tmp_path):
    executable = tmp_path / "private-command-name"
    executable.write_bytes(b"not an executable format")
    executable.chmod(0o700)
    transport = _spawn_transport([str(executable)])
    with _captured_inherited_stderr(tmp_path) as capture_path:
        with pytest.raises(BitchatConnectionError):
            await transport.start(startup_timeout=5.0)
    output = capture_path.read_text(encoding="utf-8")
    assert "wrapper launch failed (errno=" in output
    assert executable.name not in output


@requires_wrapper_platform
async def test_closed_stdout_does_not_claim_process_exited(monkeypatch):
    from medre.adapters.bitchat import transport as transport_module

    monkeypatch.setattr(transport_module, "_EXIT_REAP_GRACE_SECONDS", 0.05)
    transport = _spawn_transport(
        [sys.executable, "-I", "-c", "import os,time; os.close(1); time.sleep(10)"]
    )
    with pytest.raises(BitchatConnectionError, match="exit status unknown"):
        await transport.start(startup_timeout=2.0)
    assert not transport.running
