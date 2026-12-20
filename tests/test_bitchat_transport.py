"""Subprocess transport behavior against the bundled fake backend.

The transport is exercised through real child processes: spawn, honest
readiness, request correlation, clean shutdown with ``radio_released``
awaited, and honest failure when the backend ends before a terminal
result. These tests are the adapter's SDK-free equivalent of the family's
device-free session tests — no Bluetooth, no hardware.
"""

from __future__ import annotations

import asyncio
import json
import logging
import sys
from pathlib import Path

import pytest
from medre_bitchat_tests.helpers.async_utils import wait_until
from medre_bitchat_tests.helpers.backend_process import FakeBackendProcess

from medre.adapters.bitchat.backend_environment import backend_environment
from medre.adapters.bitchat.errors import BitchatConnectionError, BitchatSendError
from medre.adapters.bitchat.protocol import HelloInfo, RadioState, SendResult
from medre.adapters.bitchat.transport import BitchatSubprocessTransport

_logger = logging.getLogger("test.transport")

_ENV_NAMES_PROBE = (
    Path(__file__).parent / "medre_bitchat_tests" / "helpers" / "env_names_probe.py"
)

_SECRET_SHAPED_SUFFIXES = ("_TOKEN", "_SECRET", "_KEY", "_PASSWORD")
_SECRET_SHAPED_PREFIXES = ("MEDRE_", "AWS_", "PYTHON")


def _assert_no_secret_shaped_names(names: set[str]) -> None:
    for name in names:
        upper = name.upper()
        assert not upper.startswith(_SECRET_SHAPED_PREFIXES)
        assert not upper.endswith(_SECRET_SHAPED_SUFFIXES)
        assert "PROXY" not in upper


async def backend_write(transport: BitchatSubprocessTransport, payload: dict) -> None:
    """Write one control frame to the transport's own backend child.

    The transport owns the child's stdout (its reader consumes every
    frame), so tests drive stdin and observe stdout only through
    transport callbacks.
    """
    assert transport._process is not None
    assert transport._process.stdin is not None
    transport._process.stdin.write(
        (json.dumps(payload, ensure_ascii=False) + "\n").encode("utf-8")
    )
    await transport._process.stdin.drain()


async def test_start_records_hello_and_radio_state(fake_backend):
    transport = BitchatSubprocessTransport(
        command=fake_backend.argv,
        logger=_logger,
        on_message=lambda event: None,
    )
    await transport.start(startup_timeout=5.0)
    try:
        hello = transport.hello
        assert isinstance(hello, HelloInfo)
        assert hello.protocol == 1
        assert hello.peer_id
        state = transport.radio_state
        assert isinstance(state, RadioState)
        assert state.ready is True
        assert transport.running
    finally:
        await transport.stop(shutdown_timeout=3.0)


async def test_shutdown_reports_radio_released(fake_backend):
    transport = BitchatSubprocessTransport(
        command=fake_backend.argv,
        logger=_logger,
        on_message=lambda event: None,
    )
    await transport.start(startup_timeout=5.0)
    await transport.stop(shutdown_timeout=3.0)
    assert transport.goodbye is not None
    assert transport.goodbye.radio_released is True
    assert transport.goodbye.reason == "requested"
    assert transport.returncode == 0
    assert not transport.running


async def test_message_frames_reach_the_message_callback(fake_backend):
    received: list = []
    transport = BitchatSubprocessTransport(
        command=fake_backend.argv,
        logger=_logger,
        on_message=received.append,
    )
    await transport.start(startup_timeout=5.0)
    try:
        await backend_write(
            transport,
            {
                "v": 1,
                "type": "fake_emit",
                "key": "bitchat.pub.v1:cc:1700000000000:" + "aa" * 32,
                "peer_id": "cc",
                "text": "mesh text",
                "provenance": "live",
                "verified": True,
                "timestamp_ms": 1700000000000,
            },
        )
        assert await wait_until(lambda: len(received) == 1, timeout=3.0)
        assert received[0].text == "mesh text"
        assert received[0].key.startswith("bitchat.pub.v1:")
        assert received[0].provenance == "live"
    finally:
        await transport.stop(shutdown_timeout=3.0)


async def test_send_public_completes_local_handoff(fake_backend):
    transport = BitchatSubprocessTransport(
        command=fake_backend.argv,
        logger=_logger,
        on_message=lambda event: None,
    )
    await transport.start(startup_timeout=5.0)
    try:
        request_id = await transport.send_public("hello mesh")
        result = await transport.wait_send(request_id, timeout=5.0)
        assert isinstance(result, SendResult)
        assert result.state == "sent_local"
        assert result.key is not None
        assert result.key.startswith("bitchat.pub.v1:")
        assert result.links == ("fake-link-1",)
    finally:
        await transport.stop(shutdown_timeout=3.0)


async def test_send_public_reports_no_link(fake_backend_factory):
    process = await FakeBackendProcess.spawn(send_state="no_link")
    try:
        transport = BitchatSubprocessTransport(
            command=process.argv,
            logger=_logger,
            on_message=lambda event: None,
        )
        await transport.start(startup_timeout=5.0)
        try:
            request_id = await transport.send_public("hello")
            result = await transport.wait_send(request_id, timeout=5.0)
            assert result.state == "no_link"
        finally:
            await transport.stop(shutdown_timeout=3.0)
    finally:
        await process.aclose()


async def test_unready_radio_is_observed_honestly(fake_backend_factory):
    process = await FakeBackendProcess.spawn(radio_unready="controller busy")
    try:
        transport = BitchatSubprocessTransport(
            command=process.argv,
            logger=_logger,
            on_message=lambda event: None,
        )
        await transport.start(startup_timeout=5.0)
        try:
            assert transport.radio_state is not None
            assert transport.radio_state.ready is False
            assert transport.radio_state.reason == "controller busy"
        finally:
            await transport.stop(shutdown_timeout=3.0)
    finally:
        await process.aclose()


async def test_missing_binary_is_a_permanent_connection_error(tmp_path):
    transport = BitchatSubprocessTransport(
        command=[str(tmp_path / "does-not-exist"), "--headless-mesh"],
        logger=_logger,
        on_message=lambda event: None,
    )
    with pytest.raises(BitchatConnectionError) as excinfo:
        await transport.start(startup_timeout=5.0)
    assert excinfo.value.transient is False


async def test_wait_send_timeout_keeps_late_result_available(fake_backend_factory):
    process = await FakeBackendProcess.spawn(send_delay_ms=300)
    late_results: list[SendResult] = []
    try:
        transport = BitchatSubprocessTransport(
            command=process.argv,
            logger=_logger,
            on_message=lambda event: None,
            on_send_result=late_results.append,
        )
        await transport.start(startup_timeout=5.0)
        try:
            request_id = await transport.send_public("slow hello")
            with pytest.raises(asyncio.TimeoutError):
                await transport.wait_send(request_id, timeout=0.05)
            # The terminal result still arrives and reaches the late path.
            await wait_until(lambda: len(late_results) == 1, timeout=3.0)
            assert late_results[0].state == "sent_local"
            assert late_results[0].request_id == request_id
        finally:
            await transport.stop(shutdown_timeout=3.0)
    finally:
        await process.aclose()


async def test_backend_eof_fails_pending_sends(fake_backend_factory):
    process = await FakeBackendProcess.spawn(send_delay_ms=400)
    transport = BitchatSubprocessTransport(
        command=process.argv,
        logger=_logger,
        on_message=lambda event: None,
    )
    await transport.start(startup_timeout=5.0)
    request_id = await transport.send_public("doomed")
    # Kill the child mid-send: a backend that dies without a goodbye and
    # without a terminal result fails its pending sends honestly.
    assert transport._process is not None
    transport._process.kill()
    with pytest.raises(BitchatSendError) as excinfo:
        await transport.wait_send(request_id, timeout=5.0)
    assert excinfo.value.transient is False
    await transport.stop(shutdown_timeout=3.0)
    await process.aclose()


async def test_protocol_violations_are_counted_not_fatal(fake_backend):
    transport = BitchatSubprocessTransport(
        command=fake_backend.argv,
        logger=_logger,
        on_message=lambda event: None,
    )
    await transport.start(startup_timeout=5.0)
    try:
        await backend_write(
            transport, {"v": 1, "type": "fake_emit", "text": "hello", "key": "invalid"}
        )
        assert await wait_until(lambda: transport.protocol_error_count == 1)
        assert transport.running
        # The transport stays usable for a real send afterwards.
        request_id = await transport.send_public("still alive")
        result = await transport.wait_send(request_id, timeout=5.0)
        assert result.state == "sent_local"
    finally:
        await transport.stop(shutdown_timeout=3.0)


async def test_unclaimed_terminal_result_reaches_callback(fake_backend):
    unclaimed: list[SendResult] = []
    transport = BitchatSubprocessTransport(
        command=fake_backend.argv,
        logger=_logger,
        on_message=lambda event: None,
        on_send_result=unclaimed.append,
    )
    await transport.start(startup_timeout=5.0)
    try:
        first = await transport.send_public("first")
        result = await transport.wait_send(first, timeout=5.0)
        assert result.state == "sent_local"
        # Direct test input produces a terminal result the transport does not own.
        await backend_write(
            transport,
            {"v": 1, "type": "send_public", "request_id": "probe", "text": "x"},
        )
        await wait_until(
            lambda: any(
                r.request_id == "probe" and r.state == "sent_local" for r in unclaimed
            ),
            timeout=3.0,
        )
        probe = next(
            r for r in unclaimed if r.request_id == "probe" and r.state == "sent_local"
        )
        assert probe.state == "sent_local"
    finally:
        await transport.stop(shutdown_timeout=3.0)


async def test_terminal_before_wait_stays_owned(fake_backend):
    late = []
    transport = BitchatSubprocessTransport(
        command=fake_backend.argv,
        logger=_logger,
        on_message=lambda event: None,
        on_send_result=late.append,
    )
    await transport.start(startup_timeout=5.0)
    try:
        request_id = await transport.send_public("fast hello")
        assert await wait_until(
            lambda: transport._pending[request_id].future.done(), timeout=3.0
        )
        assert late == []
        result = await transport.wait_send(request_id, timeout=1.0)
        assert result.state == "sent_local"
        assert request_id not in transport._pending
    finally:
        await transport.stop(shutdown_timeout=3.0)


async def test_timeout_without_queue_admission_is_not_deferred():
    from medre.adapters.bitchat.transport import _PendingSend

    transport = BitchatSubprocessTransport(
        command=["unused"], logger=_logger, on_message=lambda event: None
    )
    future = asyncio.get_running_loop().create_future()
    transport._pending["r"] = _PendingSend(request_id="r", future=future)
    with pytest.raises(BitchatSendError, match="queue admission") as exc:
        await transport.wait_send("r", timeout=0.0)
    assert not exc.value.transient
    assert future.cancelled()
    assert "r" not in transport._pending


async def test_startup_cancellation_reaps_a_child_still_being_spawned(
    fake_backend, monkeypatch
):
    creating = asyncio.Event()
    release_spawn = asyncio.Event()
    spawn = asyncio.create_subprocess_exec

    async def start_after_release(*args, **kwargs):
        creating.set()
        await release_spawn.wait()
        return await spawn(*args, **kwargs)

    monkeypatch.setattr(asyncio, "create_subprocess_exec", start_after_release)
    transport = BitchatSubprocessTransport(
        command=fake_backend.argv, logger=_logger, on_message=lambda event: None
    )
    startup = asyncio.create_task(transport.start(startup_timeout=3))
    await asyncio.wait_for(creating.wait(), timeout=1)
    startup.cancel()
    release_spawn.set()

    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(startup, timeout=4)
    assert transport.returncode == 0
    assert transport.goodbye is not None and transport.goodbye.radio_released


async def test_shutdown_reaps_child_with_a_stalled_command_pipe(
    fake_backend, monkeypatch
):
    transport = BitchatSubprocessTransport(
        command=fake_backend.argv, logger=_logger, on_message=lambda event: None
    )
    await transport.start(startup_timeout=3)
    assert transport._process is not None and transport._process.stdin is not None

    async def stall():
        await asyncio.Future()

    monkeypatch.setattr(transport._process.stdin, "drain", stall)
    await asyncio.wait_for(transport.stop(shutdown_timeout=0.2), timeout=2)
    assert transport.returncode is not None
    assert not transport.running


async def test_active_id_refusal_does_not_resolve_the_original(fake_backend_factory):
    backend = await fake_backend_factory(send_delay_ms=500)
    await backend.aclose()
    transport = BitchatSubprocessTransport(
        command=backend.argv, logger=_logger, on_message=lambda event: None
    )
    await transport.start(startup_timeout=2)
    try:
        request_id = await transport.send_public("original")
        assert await wait_until(lambda: transport._pending[request_id].queued)
        await backend_write(
            transport,
            {"v": 1, "type": "send_public", "request_id": request_id, "text": "other"},
        )
        assert await wait_until(lambda: transport.protocol_error_count == 1)
        assert (await transport.wait_send(request_id, timeout=2)).state == "sent_local"
    finally:
        await transport.stop(shutdown_timeout=2)


async def test_stop_budget_keeps_ownership_of_a_late_spawn(fake_backend, monkeypatch):
    creating, release_spawn = asyncio.Event(), asyncio.Event()
    spawn = asyncio.create_subprocess_exec

    async def start_after_release(*args, **kwargs):
        creating.set()
        await release_spawn.wait()
        return await spawn(*args, **kwargs)

    monkeypatch.setattr(asyncio, "create_subprocess_exec", start_after_release)
    transport = BitchatSubprocessTransport(
        command=fake_backend.argv, logger=_logger, on_message=lambda event: None
    )
    startup = asyncio.create_task(transport.start(startup_timeout=0.04))
    try:
        async with asyncio.timeout(1):
            await creating.wait()
            with pytest.raises(BitchatConnectionError, match="handshake"):
                await startup
        assert transport.cleanup_pending
    finally:
        release_spawn.set()
        await transport.stop(shutdown_timeout=2)
    assert transport.returncode is not None
    assert not transport.cleanup_pending


@pytest.mark.parametrize("observed", [False, True])
def test_cancelled_wait_retains_observed_terminal_fact(observed):
    from medre.adapters.bitchat.transport import SendCancelled, _PendingSend

    async def exercise():
        transport = BitchatSubprocessTransport(
            command=[], logger=_logger, on_message=lambda event: None
        )
        future = asyncio.get_running_loop().create_future()
        transport._pending["request"] = _PendingSend("request", future)
        task = asyncio.create_task(transport.wait_send("request", 5))
        await asyncio.sleep(0)
        terminal = SendResult("request", "sent_local", "key", ("link",), (("link",),))
        if observed:
            future.set_result(terminal)
        task.cancel()
        with pytest.raises(SendCancelled) as caught:
            await task
        assert caught.value.terminal == (terminal if observed else None)
        assert "request" not in transport._pending

    asyncio.run(exercise())


class TestChildEnvironment:
    def _probe_names(self, command_platform: str, parent: dict[str, str]) -> set[str]:
        env = backend_environment(command_platform, parent)
        return set(env)

    def test_posix_allowlist_keeps_session_and_data_context(self):
        parent = {
            "PATH": "/usr/bin",
            "HOME": "/home/operator",
            "USER": "operator",
            "LOGNAME": "operator",
            "LANG": "en_US.UTF-8",
            "LC_ALL": "en_US.UTF-8",
            "LC_CTYPE": "C",
            "LC_PRIVATE_SETTING": "SENTINEL-NOT-A-SECRET",
            "lc_all": "SENTINEL-NOT-A-SECRET",
            "TMPDIR": "/tmp",
            "XDG_DATA_HOME": "/xdg-data",
            "XDG_CONFIG_HOME": "/xdg-config",
            "XDG_STATE_HOME": "/xdg-state",
            "XDG_CACHE_HOME": "/xdg-cache",
            "XDG_RUNTIME_DIR": "/run/user/1000",
            "DBUS_SESSION_BUS_ADDRESS": "unix:path=/run/user/1000/bus",
            "MEDRE_ADAPTER__SESSION__MNEMONIC": "SENTINEL-NOT-A-SECRET",
            "AWS_SECRET_ACCESS_KEY": "SENTINEL-NOT-A-SECRET",
            "SESSION_TOKEN": "SENTINEL-NOT-A-SECRET",
            "DATABASE_PASSWORD": "SENTINEL-NOT-A-SECRET",
            "SIGNING_KEY": "SENTINEL-NOT-A-SECRET",
            "HTTPS_PROXY": "SENTINEL-NOT-A-SECRET",
            "PYTHONPATH": "/sentinel-not-a-secret",
            "UNRELATED": "SENTINEL-NOT-A-SECRET",
        }
        for platform in ("linux", "darwin"):
            env = self._probe_names(platform, parent)
            assert env == {
                "PATH",
                "HOME",
                "USER",
                "LOGNAME",
                "LANG",
                "LC_ALL",
                "LC_CTYPE",
                "TMPDIR",
                "XDG_DATA_HOME",
                "XDG_CONFIG_HOME",
                "XDG_STATE_HOME",
                "XDG_CACHE_HOME",
                "XDG_RUNTIME_DIR",
                "DBUS_SESSION_BUS_ADDRESS",
            }
            _assert_no_secret_shaped_names(env)

    def test_windows_allowlist_keeps_system_context(self):
        parent = {
            "SYSTEMROOT": r"C:\Windows",
            "SYSTEMDRIVE": "C:",
            "PATH": r"C:\Windows",
            "PATHEXT": ".EXE",
            "TEMP": r"C:\Temp",
            "TMP": r"C:\Temp",
            "USERPROFILE": r"C:\Users\operator",
            "APPDATA": r"C:\Users\operator\AppData\Roaming",
            "LOCALAPPDATA": r"C:\Users\operator\AppData\Local",
            "HOME": "/home/operator",
            "TMPDIR": "/tmp",
            "MEDRE_ADAPTER__SESSION__MNEMONIC": "SENTINEL-NOT-A-SECRET",
            "AWS_SECRET_ACCESS_KEY": "SENTINEL-NOT-A-SECRET",
        }
        env = self._probe_names("win32", parent)
        assert env == {
            "SYSTEMROOT",
            "SYSTEMDRIVE",
            "PATH",
            "PATHEXT",
            "TEMP",
            "TMP",
            "USERPROFILE",
            "APPDATA",
            "LOCALAPPDATA",
        }
        _assert_no_secret_shaped_names(env)

    def test_absent_parent_names_stay_absent(self):
        env = backend_environment("linux", {"PATH": "/usr/bin"})
        assert set(env) == {"PATH"}

    async def test_spawned_child_receives_explicit_environment_only(
        self, tmp_path, monkeypatch
    ):
        # The backend child inherits the whole process environment today:
        # MEDRE's documented way to carry runtime secrets is the
        # environment, so every other transport's tokens reach the
        # Bluetooth binary. The spawn path must hand the child an explicit
        # small environment instead.
        monkeypatch.setenv("MEDRE_ADAPTER__SESSION__MNEMONIC", "SENTINEL-NOT-A-SECRET")
        monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "SENTINEL-NOT-A-SECRET")
        monkeypatch.setenv("HTTPS_PROXY", "SENTINEL-NOT-A-SECRET")
        monkeypatch.setenv("PYTHONPATH", "/sentinel-not-a-secret")
        monkeypatch.setenv("XDG_DATA_HOME", str(tmp_path / "xdg-data"))
        names_file = tmp_path / "child-env-names.txt"
        command = [sys.executable, "-I", str(_ENV_NAMES_PROBE), str(names_file)]
        transport = BitchatSubprocessTransport(
            command=command, logger=_logger, on_message=lambda event: None
        )
        await transport._spawn()
        assert transport._process is not None
        returncode = await transport._process.wait()
        if transport._reader_task is not None:
            await asyncio.shield(transport._reader_task)
        assert returncode == 0
        names = set(names_file.read_text(encoding="utf-8").split())
        for sentinel in (
            "MEDRE_ADAPTER__SESSION__MNEMONIC",
            "AWS_SECRET_ACCESS_KEY",
            "HTTPS_PROXY",
            "PYTHONPATH",
        ):
            assert sentinel not in names
        if sys.platform == "win32":
            assert {"PATH", "SYSTEMROOT"} <= names
        else:
            assert {"PATH", "HOME", "XDG_DATA_HOME"} <= names
        _assert_no_secret_shaped_names(names)


async def test_concurrent_sends_follow_one_submission_order(fake_backend_factory):
    """Concurrent sends reach the backend in one deterministic wire order.

    The transport serializes every submission — encode, stdin drain, the
    ``before_submit`` hook, and the frame write — under one lock held for
    the whole critical section. A sender parked inside its hook therefore
    holds the section: later senders queue behind it in arrival order and
    cannot pass it, whatever their own hooks do. The fake backend reads
    stdin lines sequentially and echoes each admitted send back, so the
    echo order records the wire order exactly.
    """
    process = await fake_backend_factory(echo_sends=True)
    try:
        echoes: list = []
        gates = [asyncio.Event() for _ in range(3)]
        transport = BitchatSubprocessTransport(
            command=process.argv,
            logger=_logger,
            on_message=lambda event: echoes.append(event),
        )
        await transport.start(startup_timeout=5.0)
        try:

            async def send(index: int) -> SendResult:
                request_id = await transport.send_public(
                    f"m{index}", before_submit=gates[index].wait
                )
                return await transport.wait_send(request_id, timeout=5.0)

            # All three tasks start in one fixed order; the first enters
            # the critical section and parks in its hook, the rest queue
            # on the submission lock behind it.
            sends = [asyncio.create_task(send(index)) for index in range(3)]
            await wait_until(
                lambda: transport._stdin_lock.locked() and not echoes,
                timeout=3.0,
            )
            # The parked holder has not registered yet, and the queued
            # senders must not have registered either: while one sender
            # holds the critical section, no other frame may reach the
            # pending table or the wire.
            assert not transport._pending
            # Release the parked hooks in a scrambled order. The wire
            # order must stay the critical-section order, not the order
            # in which the hooks were released.
            for index in (1, 2, 0):
                gates[index].set()
            results = await asyncio.gather(*sends)
            assert [result.state for result in results] == ["sent_local"] * 3
            assert len({result.key for result in results}) == 3
            assert [event.text for event in echoes] == ["m0", "m1", "m2"]
        finally:
            await transport.stop(shutdown_timeout=3.0)
    finally:
        await process.aclose()
