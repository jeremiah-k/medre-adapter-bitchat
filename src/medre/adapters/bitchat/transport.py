"""Subprocess transport for the Witchat headless public-mesh interface.

:class:`BitchatSubprocessTransport` owns one backend child process. It
spawns the configured argv, reads the v1 newline-delimited JSON contract
from the child's stdout, writes commands to its stdin, correlates send
results by ``request_id``, tracks radio state honestly, and shuts the
child down with the ``shutdown`` command — awaiting ``goodbye`` with
``radio_released`` rather than killing a radio owner. On Linux the
child is spawned through a parent-death exec wrapper
(:mod:`medre.adapters.bitchat.backend_launcher`) so it cannot outlive
this process; every POSIX child leads its own process group for
group-wide escalation, and a graceful stop terminates and reaps the
child on every platform.

Ownership and bounds
--------------------
- The reader is a dedicated task that always drains stdout: the backend
  stops with a failing exit status when its 128-line stdout backlog
  fills, so the transport never lets that backlog grow.
- The backend applies backpressure itself (32-line command backlog); the
  writer drains previously buffered bytes before admitting a command, so
  backpressure remains bounded without confusing a submitted command with
  a pre-submission timeout.
- Every in-flight send is one pending entry keyed by a unique
  ``request_id``. A terminal result resolves the waiter; results that
  arrive after the waiter stopped waiting are reported through the
  ``on_send_result`` callback so deferred work can still be finalized.
- Protocol-violating lines never crash the transport: they are counted,
  reported through ``on_protocol_error``, and the stream continues, the
  same way the backend refuses bad input with an ``error`` event.
- stdin/stdout carry protocol lines only. Where no parent-death wrapper
  wraps the spawn, the backend's console logs go to stderr and are
  deliberately discarded — honest failure reasons arrive through
  ``radio_state`` and ``goodbye`` on the protocol channel. Where the
  wrapper wraps the spawn (Linux), the child inherits this process's
  stderr so a wrapper refusal (for example ``prctl`` blocked by
  hardened-container seccomp) states its reason there. The wrapper
  redirects backend stderr before exec, preserving the console boundary.
- A backend exit the adapter did not command keeps a warning; a
  commanded stop whose ``goodbye`` confirmation never arrived is
  reported at info level, because the stop itself was intentional.
"""

from __future__ import annotations

import asyncio
import logging
import os
import shutil
import signal
import sys
from dataclasses import dataclass
from typing import Any, Awaitable, Callable

from medre.adapters.bitchat import backend_launcher, protocol
from medre.adapters.bitchat.backend_environment import backend_environment
from medre.adapters.bitchat.errors import (
    BitchatConnectionError,
    BitchatProtocolError,
    BitchatSendError,
)
from medre.adapters.bitchat.identity import parse_file_key, parse_message_key
from medre.adapters.bitchat.limits import MAX_STDOUT_LINE_BYTES, PROTOCOL_VERSION
from medre.adapters.bitchat.protocol import (
    FileEvent,
    Goodbye,
    HelloInfo,
    MessageEvent,
    ParsedBackendFrame,
    RadioState,
    SendResult,
)

__all__ = ["BitchatSubprocessTransport", "SendCancelled"]

# A pre-hello exit has usually been reaped by the time its EOF wakes
# ``start``; this grace only covers a reap that lands late, so the
# failure message reports the observed status instead of ``None``.
_EXIT_REAP_GRACE_SECONDS = 1.0


@dataclass(slots=True)
class _PendingSend:
    """One in-flight send_public awaiting its terminal result."""

    request_id: str
    future: asyncio.Future[SendResult]
    queued: bool = False
    # Submission owns the terminal result until its caller relinquishes it.
    claimed: bool = True
    file: bool = False


class SendCancelled(asyncio.CancelledError):
    """Cancellation after submission, retaining any observed terminal result."""

    def __init__(self, terminal: SendResult | None) -> None:
        super().__init__()
        self.terminal = terminal


class BitchatSubprocessTransport:
    """One owned Witchat headless backend subprocess.

    Parameters
    ----------
    command:
        Backend argv. Spawned with pipes on stdin/stdout; no shell.
    logger:
        Adapter-scoped logger for content-free transport diagnostics.
    on_message:
        Synchronous callback for every backend ``message`` frame.
    on_hello:
        Synchronous callback for the backend ``hello`` frame.
    on_radio_state:
        Synchronous callback for every ``radio_state`` frame.
    on_send_result:
        Synchronous callback for send results no waiter claimed — the
        deferred-delivery completion path.
    on_protocol_error:
        Synchronous callback receiving the content-free failure detail
        for each refused backend line.
    on_exited:
        Synchronous callback when the backend process ends for any
        reason (EOF, crash, shutdown) with the return code or ``None``.
    """

    def __init__(
        self,
        *,
        command: list[str],
        logger: logging.Logger,
        on_message: Callable[[MessageEvent | FileEvent], None],
        on_hello: Callable[[HelloInfo], None] | None = None,
        on_radio_state: Callable[[RadioState], None] | None = None,
        on_send_result: Callable[[SendResult], None] | None = None,
        on_protocol_error: Callable[[str], None] | None = None,
        on_exited: Callable[[int | None], None] | None = None,
    ) -> None:
        self._command = list(command)
        self._logger = logger
        self._on_message = on_message
        self._on_hello = on_hello
        self._on_radio_state = on_radio_state
        self._on_send_result = on_send_result
        self._on_protocol_error = on_protocol_error
        self._on_exited = on_exited

        self._process: asyncio.subprocess.Process | None = None
        self._spawn_task: asyncio.Task[None] | None = None
        self._reader_task: asyncio.Task[None] | None = None
        self._hello: HelloInfo | None = None
        self._radio_state: RadioState | None = None
        self._goodbye: Goodbye | None = None
        self._pending: dict[str, _PendingSend] = {}
        self._stdin_lock = asyncio.Lock()
        self._protocol_error_count: int = 0
        self._started: bool = False
        self._admission_closed = False
        self._stop_task: asyncio.Task[None] | None = None
        # Set when this cleanup commanded the backend's shutdown; an exit
        # without it is unexpected and keeps its warning.
        self._commanded_stop = False

        self._message_dispatch = asyncio.Event()
        self._messages_enabled = False
        self._hello_event = asyncio.Event()
        self._radio_state_event = asyncio.Event()
        self._goodbye_event = asyncio.Event()

    # -- Introspection ------------------------------------------------------

    @property
    def hello(self) -> HelloInfo | None:
        """The backend ``hello`` frame, or ``None`` before it arrived."""
        return self._hello

    @property
    def radio_state(self) -> RadioState | None:
        """The latest ``radio_state`` snapshot, or ``None`` before one arrived."""
        return self._radio_state

    @property
    def goodbye(self) -> Goodbye | None:
        """The backend ``goodbye`` frame, or ``None`` while running."""
        return self._goodbye

    @property
    def running(self) -> bool:
        """Whether the backend process is alive and the reader is active."""
        process = self._process
        return (
            self._started
            and process is not None
            and process.returncode is None
            and not self._admission_closed
            and self._stop_task is None
            and not self._goodbye_event.is_set()
        )

    @property
    def returncode(self) -> int | None:
        """Backend exit status once observed; ``None`` while unknown."""
        return self._process.returncode if self._process is not None else None

    @property
    def protocol_error_count(self) -> int:
        """Cumulative count of refused backend lines."""
        return self._protocol_error_count

    # -- Lifecycle ----------------------------------------------------------

    async def start(self, startup_timeout: float) -> None:
        """Spawn the backend and wait for ``hello`` plus a ``radio_state``.

        Raises
        ------
        BitchatConnectionError
            If the configured argv cannot spawn, the backend exits before
            the handshake completes, the reported protocol version is not
            supported, or the handshake exceeds *startup_timeout*.
            Protocol mismatches and unspawnable commands are permanent;
            an exiting child is transient (a busy or absent radio
            controller can recover on a later start).
        """
        if self._spawn_task is not None:
            raise BitchatConnectionError(
                "bitchat transport already started", transient=False
            )
        self._spawn_task = asyncio.create_task(
            self._spawn(), name="bitchat-backend-spawn"
        )
        try:
            async with asyncio.timeout(startup_timeout):
                await asyncio.shield(self._spawn_task)
                if self._stop_task is not None:
                    raise asyncio.CancelledError("backend startup was stopped")
                await self._hello_event.wait()
                if self._hello is None:
                    process = self._process
                    assert process is not None
                    # The reader observed EOF; the exit status can land
                    # one reap after the EOF, so grant a brief grace and
                    # report what actually happened. A bare exit code 1
                    # cannot separate a wrapper refusal from an ordinary
                    # early crash, so this failure stays transient — the
                    # refusal reason rides the inherited stderr instead.
                    try:
                        async with asyncio.timeout(_EXIT_REAP_GRACE_SECONDS):
                            await process.wait()
                    except TimeoutError:
                        pass
                    if process.returncode is None:
                        raise BitchatConnectionError(
                            "backend handshake ended before hello (exit status unknown)"
                        )
                    raise BitchatConnectionError(
                        f"backend exited before hello (exit={process.returncode})"
                    )
                if self._hello.protocol != PROTOCOL_VERSION:
                    raise BitchatConnectionError(
                        f"backend reports protocol version {self._hello.protocol}, "
                        f"adapter implements {PROTOCOL_VERSION}",
                        transient=False,
                    )
                await self._radio_state_event.wait()
                if self._radio_state is None or not self.running:
                    raise BitchatConnectionError("backend exited during startup")
                self._messages_enabled = True
                self._message_dispatch.set()
        except TimeoutError as exc:
            await self.stop(shutdown_timeout=startup_timeout)
            raise BitchatConnectionError(
                f"backend handshake not observed within {startup_timeout}s"
            ) from exc
        except (asyncio.CancelledError, BitchatConnectionError):
            await self.stop(shutdown_timeout=startup_timeout)
            raise

    async def _spawn(self) -> None:
        env = backend_environment(sys.platform, os.environ)
        wrapped = backend_launcher.spawns_parent_death_wrapper()
        if wrapped:
            # The wrapper execs the backend in its own process, so an
            # unspawnable command arrives as an immediate child exit
            # instead of a spawn error. Resolve the configured command up
            # front against the child's own PATH to keep the permanent
            # not-found refusal honest.
            if shutil.which(self._command[0], path=env.get("PATH")) is None:
                if os.path.exists(self._command[0]):
                    raise BitchatConnectionError(
                        "cannot spawn Witchat backend (PermissionError)",
                        transient=False,
                    )
                raise BitchatConnectionError(
                    "configured Witchat backend not found; "
                    "build the pinned revision (see docs/BACKEND.md) or point "
                    "backend_command at an existing binary",
                    transient=False,
                )
        spawn_kwargs: dict[str, Any] = {
            "env": env,
            "stdin": asyncio.subprocess.PIPE,
            "stdout": asyncio.subprocess.PIPE,
            # Where the wrapper wraps the spawn, the child inherits this
            # process's stderr so a wrapper refusal — prctl blocked by
            # hardened-container seccomp — states its reason instead of
            # failing blind into an endless transient retry. Without the
            # wrapper stderr is discarded at spawn; the wrapper redirects
            # it before exec on Linux.
            "stderr": None if wrapped else asyncio.subprocess.DEVNULL,
            "limit": MAX_STDOUT_LINE_BYTES,
        }
        if backend_launcher.child_leads_group():
            spawn_kwargs["start_new_session"] = True
        try:
            self._process = await asyncio.create_subprocess_exec(
                *backend_launcher.spawn_argv(self._command, parent_pid=os.getpid()),
                **spawn_kwargs,
            )
        except FileNotFoundError as exc:
            raise BitchatConnectionError(
                "configured Witchat backend not found; "
                "build the pinned revision (see docs/BACKEND.md) or point "
                "backend_command at an existing binary",
                transient=False,
            ) from exc
        except (PermissionError, OSError) as exc:
            raise BitchatConnectionError(
                f"cannot spawn Witchat backend ({type(exc).__name__})",
                transient=not isinstance(exc, PermissionError),
            ) from exc

        assert self._process is not None
        assert self._process.stdout is not None
        self._reader_task = asyncio.create_task(
            self._read_loop(self._process.stdout), name="bitchat-backend-reader"
        )
        self._started = True

    def close_admission(self) -> None:
        """Fence new commands before asynchronous process cleanup begins."""
        self._admission_closed = True

    async def stop(self, shutdown_timeout: float) -> None:
        """Own one shutdown and keep draining stdout until the child exits."""
        self.close_admission()
        self._message_dispatch.set()
        if self._stop_task is None and self._spawn_task is not None:
            self._stop_task = asyncio.create_task(
                self._stop_process(self._spawn_task, max(0.0, shutdown_timeout)),
                name="bitchat-backend-stop",
            )
            self._stop_task.add_done_callback(self._observe_cleanup)
        task = self._stop_task
        if task is None:
            return
        done, _ = await asyncio.wait({task}, timeout=max(0.0, shutdown_timeout))
        if done:
            task.result()
        else:
            self._logger.warning(
                "bitchat backend cleanup continues after the stop budget"
            )

    def _observe_cleanup(self, task: asyncio.Task[None]) -> None:
        if not task.cancelled() and task.exception() is not None:
            self._logger.warning("bitchat backend process cleanup failed")

    @property
    def cleanup_pending(self) -> bool:
        """Whether shutdown still owns an unfinished process cleanup."""
        return self._stop_task is not None and not self._stop_task.done()

    @property
    def owns_backend(self) -> bool:
        """Whether an unfinished cleanup or a live child excludes replacement."""
        return self.cleanup_pending or (
            self._process is not None and self._process.returncode is None
        )

    async def _stop_process(self, spawn: asyncio.Task[None], timeout: float) -> None:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        try:
            # A cancelled startup may have a child already in flight.
            await spawn
        except BitchatConnectionError:
            return
        process = self._process
        assert process is not None
        escalation_budget = min(0.5, timeout / 4)
        graceful = deadline - escalation_budget
        interrupt = deadline - min(0.2, escalation_budget / 2)
        terminate = deadline - min(0.1, escalation_budget / 4)
        if process.returncode is None:
            try:
                async with asyncio.timeout_at(graceful):
                    if not self._goodbye_event.is_set() and process.stdin is not None:
                        process.stdin.write(
                            (protocol.encode_shutdown() + "\n").encode("utf-8")
                        )
                        await process.stdin.drain()
                        # Only a delivered shutdown command makes this
                        # exit commanded; a write or drain that raised
                        # means the backend was already going away.
                        self._commanded_stop = True
                    await process.wait()
            except (TimeoutError, OSError):
                self._logger.warning("bitchat backend did not exit; interrupting")
                try:
                    process.send_signal(signal.SIGINT)
                    async with asyncio.timeout_at(interrupt):
                        await process.wait()
                except (TimeoutError, OSError, ValueError):
                    self._terminate_group(process)
                    try:
                        async with asyncio.timeout_at(terminate):
                            await process.wait()
                    except (TimeoutError, OSError, ValueError):
                        self._kill_group(process)
                        try:
                            async with asyncio.timeout_at(deadline):
                                await process.wait()
                        except TimeoutError:
                            self._logger.warning(
                                "bitchat backend did not reap within the stop budget"
                            )
                            # A child created after the public deadline still
                            # belongs to this cleanup task until it is reaped.
                            await process.wait()

        if self._reader_task is not None:
            try:
                async with asyncio.timeout_at(deadline):
                    await asyncio.shield(self._reader_task)
            except TimeoutError:
                self._reader_task.cancel()
                await asyncio.gather(self._reader_task, return_exceptions=True)
        self._started = False
        if self._goodbye is not None and self._goodbye.radio_released:
            if self._goodbye.os_held_links_known is not True:
                self._logger.debug("bitchat backend OS connection census is incomplete")
        elif self._commanded_stop:
            # The adapter commanded this stop; its outcome is an honest
            # observation, not a fault.
            self._logger.info(
                "bitchat backend stopped on command without a goodbye "
                "radio-release confirmation"
            )
        else:
            self._logger.warning(
                "bitchat backend exited without the shutdown command; "
                "radio release is unconfirmed"
            )

    def _terminate_group(self, process: asyncio.subprocess.Process) -> None:
        """SIGTERM the backend's whole process group, where the OS allows."""
        if not backend_launcher.child_leads_group():
            return
        try:
            os.killpg(process.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass

    def _kill_group(self, process: asyncio.subprocess.Process) -> None:
        """SIGKILL the backend's whole process group, or the process alone."""
        if backend_launcher.child_leads_group():
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        else:
            try:
                process.kill()
            except ProcessLookupError:
                pass

    def _fail_pending_sends(self) -> None:
        """Fail every unresolved send with an honest connection error."""
        for pending in list(self._pending.values()):
            if not pending.claimed:
                self._pending.pop(pending.request_id, None)
                pending.future.cancel()
                continue
            if not pending.future.done():
                pending.future.set_exception(
                    BitchatSendError(
                        "backend ended before a terminal send result arrived "
                        f"(state so far: {'queued' if pending.queued else 'none'}); "
                        "inspect the mesh before replay",
                        transient=False,
                    )
                )

    # -- Commands -----------------------------------------------------------

    async def send_public(
        self, text: str, *, before_submit: Callable[[], Awaitable[None]] | None = None
    ) -> str:
        """Submit one ``send_public`` request and return its ``request_id``.

        The caller awaits the terminal result through :meth:`wait_send`.
        Raises :class:`BitchatSendError` when the transport is not running
        or the serialized line exceeds the backend's stdin bound — the
        same refusal the backend itself would apply, applied before the
        wire.
        """
        return await self._submit(
            lambda request_id: protocol.encode_send_public(request_id, text),
            before_submit=before_submit,
        )

    async def send_public_file(
        self,
        *,
        filename: str | None,
        mime_type: str,
        data: bytes,
        before_submit: Callable[[], Awaitable[None]] | None = None,
    ) -> str:
        """Send bytes using the backend's advertised public file support."""
        limit = self._hello.public_file_max_bytes if self._hello is not None else None
        if limit is None or len(data) > limit:
            raise BitchatSendError(
                "public file exceeds backend capability", transient=False
            )
        return await self._submit(
            lambda request_id: protocol.encode_send_public_file(
                request_id, filename=filename, mime_type=mime_type, data=data
            ),
            before_submit=before_submit,
            file=True,
        )

    async def _submit(
        self,
        encode: Callable[[str], str],
        *,
        before_submit: Callable[[], Awaitable[None]] | None,
        file: bool = False,
    ) -> str:
        async with self._stdin_lock:
            stdin = self._running_stdin()
            request_id = protocol.new_send_request_id()
            try:
                line = encode(request_id)
            except BitchatProtocolError as exc:
                raise BitchatSendError(str(exc), transient=False) from exc
            # Drain previously buffered bytes before this command. Once write
            # returns, only the backend's protocol can resolve this send.
            try:
                await stdin.drain()
            except OSError as exc:
                raise BitchatSendError(
                    "backend stdin refused the send", transient=True
                ) from exc
            stdin = self._running_stdin()
            if before_submit is not None:
                await before_submit()
                stdin = self._running_stdin()

            future: asyncio.Future[SendResult] = (
                asyncio.get_running_loop().create_future()
            )
            self._pending[request_id] = _PendingSend(request_id, future, file=file)
            try:
                stdin.write((line + "\n").encode("utf-8"))
            except OSError as exc:
                self.forget_send(request_id)
                raise BitchatSendError(
                    "backend stdin failed; inspect the mesh before replay",
                    transient=False,
                ) from exc
            return request_id

    def _running_stdin(self) -> asyncio.StreamWriter:
        if not self.running or self._process is None or self._process.stdin is None:
            raise BitchatSendError("bitchat backend is not running", transient=True)
        return self._process.stdin

    def forget_send(self, request_id: str) -> None:
        pending = self._pending.pop(request_id, None)
        if pending is None:
            return
        if pending.future.done() and not pending.future.cancelled():
            pending.future.exception()
        else:
            pending.future.cancel()

    async def wait_send(self, request_id: str, timeout: float) -> SendResult:
        """Wait for one send's terminal result within *timeout* seconds.

        Claims the result for this waiter: any terminal ``send_result``
        for *request_id* resolves the returned future instead of firing
        the late-result callback. Intermediate ``queued`` results are
        recorded and the wait continues — ``queued`` is admission, never
        a terminal fact.

        Raises
        ------
        TimeoutError
            When queue admission was observed but no terminal result arrived
            in time. The pending entry stays registered for deferred feedback.
        BitchatSendError
            When the backend refused the request (``error`` event with a
            matching ``request_id``) or died before any terminal result.
        """
        pending = self._pending.get(request_id)
        if pending is None:
            raise BitchatSendError(
                "no terminal result is available for the submitted send; "
                "inspect the mesh before replay",
                transient=False,
            )
        pending.claimed = True
        try:
            # asyncio.wait_for on Python 3.11 can swallow caller cancellation
            # when the shielded future resolves in the same event-loop turn.
            async with asyncio.timeout(timeout):
                return await asyncio.shield(pending.future)
        except TimeoutError:
            # A terminal frame may have resolved the future at the deadline.
            if pending.future.done():
                return pending.future.result()
            if not pending.queued:
                self._pending.pop(request_id, None)
                pending.future.cancel()
                raise BitchatSendError(
                    "backend did not acknowledge queue admission before the deadline; "
                    "inspect the mesh before replay",
                    transient=False,
                ) from None
            pending.claimed = False
            raise
        except asyncio.CancelledError:
            terminal = None
            if pending.future.done() and not pending.future.cancelled():
                if pending.future.exception() is None:
                    terminal = pending.future.result()
            self._pending.pop(request_id, None)
            pending.future.cancel()
            raise SendCancelled(terminal) from None
        finally:
            if pending.future.done():
                self._pending.pop(request_id, None)
                if not pending.future.cancelled():
                    pending.future.exception()

    async def request_radio_state(self) -> None:
        """Ask the backend for an on-demand ``radio_state`` observation."""
        if not self.running:
            return
        process = self._process
        if process is None or process.stdin is None:
            return
        try:
            process.stdin.write(
                (protocol.encode_radio_state_request() + "\n").encode("utf-8")
            )
            await process.stdin.drain()
        except (BrokenPipeError, ConnectionResetError, OSError):
            pass

    # -- Reader loop --------------------------------------------------------

    async def _read_loop(self, stdout: asyncio.StreamReader) -> None:
        """Drain backend stdout until EOF, dispatching typed frames."""
        try:
            while True:
                try:
                    raw = await stdout.readline()
                except OSError:
                    self._record_protocol_error("backend stdout read failed")
                    break
                except ValueError:
                    # ValueError: a line exceeded the stream limit. The
                    # backend never sends such lines; count it honestly.
                    self._record_protocol_error("backend line exceeded stream limit")
                    continue
                if not raw:
                    break
                try:
                    line = raw.decode("utf-8")
                except UnicodeDecodeError:
                    self._record_protocol_error("backend line is not valid UTF-8")
                    continue
                try:
                    frame = protocol.parse_line(line)
                except BitchatProtocolError as exc:
                    self._record_protocol_error(str(exc))
                    continue
                if isinstance(frame, (MessageEvent, FileEvent)):
                    if (
                        not self._hello_event.is_set()
                        or not self._radio_state_event.is_set()
                    ):
                        self._record_protocol_error(
                            "message preceded backend handshake"
                        )
                        continue
                    await self._message_dispatch.wait()
                    if not self._messages_enabled:
                        continue
                self._dispatch(frame)
        finally:
            self._goodbye_event.set()
            self._hello_event.set()
            self._radio_state_event.set()
            self._fail_pending_sends()
            if self._on_exited is not None:
                self._on_exited(self.returncode)

    def _record_protocol_error(self, detail: str) -> None:
        self._protocol_error_count += 1
        if self._on_protocol_error is not None:
            self._on_protocol_error(detail)

    def _dispatch(self, frame: ParsedBackendFrame) -> None:
        if isinstance(frame, HelloInfo):
            if self._hello is not None:
                self._record_protocol_error("duplicate backend hello")
                return
            self._hello = frame
            self._hello_event.set()
            if self._on_hello is not None:
                self._on_hello(frame)
        elif isinstance(frame, RadioState):
            self._radio_state = frame
            self._radio_state_event.set()
            if self._on_radio_state is not None:
                self._on_radio_state(frame)
        elif isinstance(frame, MessageEvent):
            self._on_message(frame)
        elif isinstance(frame, FileEvent):
            limit = (
                self._hello.public_file_max_bytes if self._hello is not None else None
            )
            if limit is None or len(frame.data) > limit:
                self._record_protocol_error("file exceeds backend capability")
                return
            self._on_message(frame)
        elif isinstance(frame, SendResult):
            self._dispatch_send_result(frame)
        elif isinstance(frame, Goodbye):
            self._goodbye = frame
            self._goodbye_event.set()
        elif isinstance(frame, protocol.ErrorEvent):
            self._dispatch_error(frame)

    def _dispatch_send_result(self, result: SendResult) -> None:
        pending = self._pending.get(result.request_id)
        if pending is None:
            if self._on_send_result is not None:
                self._on_send_result(result)
            return
        if result.state == "queued":
            pending.queued = True
            return
        if pending.future.done():
            return
        if result.state == "sent_local":
            parse_key = parse_file_key if pending.file else parse_message_key
            parsed = parse_key(result.key)
            if parsed is None or (
                pending.file
                and self._hello is not None
                and parsed.sender != self._hello.peer_id
            ):
                self._record_protocol_error(
                    "send result does not match the submitted command"
                )
                result = SendResult(result.request_id, "uncertain", None, (), ())
        pending.future.set_result(result)
        if not pending.claimed:
            self._pending.pop(result.request_id, None)
            if self._on_send_result is not None:
                self._on_send_result(result)

    def _dispatch_error(self, error: protocol.ErrorEvent) -> None:
        if error.request_id is None:
            return
        pending = self._pending.get(error.request_id)
        if pending is None:
            return
        if pending.queued:
            # An admitted request must complete with a terminal send_result.
            # A command error cannot revoke its earlier admission.
            self._record_protocol_error("command error for an admitted send")
            return
        if not pending.future.done():
            pending.future.set_exception(
                BitchatSendError(
                    "backend refused the send",
                    transient=False,
                )
            )
