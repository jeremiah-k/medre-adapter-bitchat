"""Subprocess transport for the Witchat headless public-mesh interface.

:class:`BitchatSubprocessTransport` owns one backend child process. It
spawns the configured argv, reads the v1 newline-delimited JSON contract
from the child's stdout, writes commands to its stdin, correlates send
results by ``request_id``, tracks radio state honestly, and shuts the
child down with the ``shutdown`` command — awaiting ``goodbye`` with
``radio_released`` rather than killing a radio owner.

Ownership and bounds
--------------------
- The reader is a dedicated task that always drains stdout: the backend
  stops with a failing exit status when its 128-line stdout backlog
  fills, so the transport never lets that backlog grow.
- The backend applies backpressure itself (32-line command backlog); the
  writer awaits ``drain()`` after every command so a saturated backend
  pushes back through the pipe instead of growing unbounded queues.
- Every in-flight send is one pending entry keyed by a unique
  ``request_id``. A terminal result resolves the waiter; results that
  arrive after the waiter stopped waiting are reported through the
  ``on_send_result`` callback so deferred work can still be finalized.
- Protocol-violating lines never crash the transport: they are counted,
  reported through ``on_protocol_error``, and the stream continues, the
  same way the backend refuses bad input with an ``error`` event.
- stdin/stdout carry protocol lines only; the backend's console logs go
  to stderr and are deliberately discarded here — honest failure reasons
  arrive through ``radio_state`` and ``goodbye`` on the protocol channel.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from typing import Callable

from medre.adapters.bitchat import protocol
from medre.adapters.bitchat.errors import (
    BitchatConnectionError,
    BitchatProtocolError,
    BitchatSendError,
)
from medre.adapters.bitchat.limits import PROTOCOL_VERSION
from medre.adapters.bitchat.protocol import (
    Goodbye,
    HelloInfo,
    MessageEvent,
    ParsedBackendFrame,
    RadioState,
    SendResult,
)

__all__ = ["BitchatSubprocessTransport"]


@dataclass(slots=True)
class _PendingSend:
    """One in-flight send_public awaiting its terminal result."""

    request_id: str
    future: asyncio.Future[SendResult]
    queued: bool = False
    # Submission owns the terminal result until its caller relinquishes it.
    claimed: bool = True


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
        on_message: Callable[[MessageEvent], None],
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
        self._reader_task: asyncio.Task[None] | None = None
        self._hello: HelloInfo | None = None
        self._radio_state: RadioState | None = None
        self._goodbye: Goodbye | None = None
        self._returncode: int | None = None
        self._pending: dict[str, _PendingSend] = {}
        self._next_request_id: int = 0
        self._protocol_error_count: int = 0
        self._started: bool = False
        self._stopping: bool = False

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
        return self._started and not self._goodbye_event.is_set()

    @property
    def returncode(self) -> int | None:
        """Backend exit status once observed; ``None`` while unknown."""
        return self._returncode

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
        if self._started:
            raise BitchatConnectionError(
                "bitchat transport already started", transient=False
            )
        try:
            self._process = await asyncio.create_subprocess_exec(
                *self._command,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL,
            )
        except FileNotFoundError as exc:
            raise BitchatConnectionError(
                f"configured Witchat backend not found at {self._command[0]!r}; "
                "build the pinned revision (see docs/BACKEND.md) or point "
                "backend_command at an existing binary",
                transient=False,
            ) from exc
        except (PermissionError, OSError) as exc:
            raise BitchatConnectionError(
                f"cannot spawn backend {self._command[0]!r}: {exc}",
                transient=not isinstance(exc, PermissionError),
            ) from exc

        assert self._process is not None
        assert self._process.stdout is not None
        self._reader_task = asyncio.create_task(
            self._read_loop(self._process.stdout), name="bitchat-backend-reader"
        )
        self._started = True

        try:
            await asyncio.wait_for(self._hello_event.wait(), timeout=startup_timeout)
        except TimeoutError as exc:
            await self._terminate_unresponsive(exc)
            raise BitchatConnectionError(
                f"backend hello not observed within {startup_timeout}s"
            ) from exc
        assert self._hello is not None
        if self._hello.protocol != PROTOCOL_VERSION:
            await self.stop(shutdown_timeout=startup_timeout)
            raise BitchatConnectionError(
                f"backend reports protocol version {self._hello.protocol}, "
                f"adapter implements {PROTOCOL_VERSION}",
                transient=False,
            )

        try:
            await asyncio.wait_for(
                self._radio_state_event.wait(), timeout=startup_timeout
            )
        except TimeoutError as exc:
            await self._terminate_unresponsive(exc)
            raise BitchatConnectionError(
                f"backend radio_state not observed within {startup_timeout}s"
            ) from exc

    async def _terminate_unresponsive(self, cause: Exception) -> None:
        """Kill a backend that failed the startup handshake."""
        self._logger.warning(
            "bitchat backend failed the startup handshake; terminating child"
        )
        try:
            await self.stop(shutdown_timeout=2.0)
        except Exception:
            pass
        del cause

    async def stop(self, shutdown_timeout: float) -> None:
        """Shut the backend down through the contract, awaiting radio release.

        Sends the ``shutdown`` command and waits for ``goodbye`` with
        ``radio_released`` — the backend owns the Bluetooth radio and the
        contract's shutdown path is the only honest handback. SIGINT
        (``interrupt``) is the documented fallback; the process is killed
        only when even that fails within the deadline, and the exit status
        stays observable in :attr:`returncode` either way. In-flight send
        waiters are failed honestly once the child is gone.
        """
        if not self._started:
            return
        self._stopping = True
        process = self._process
        if process is None or process.stdin is None:
            return

        if not self._goodbye_event.is_set():
            try:
                process.stdin.write((protocol.encode_shutdown() + "\n").encode("utf-8"))
                await process.stdin.drain()
            except (BrokenPipeError, ConnectionResetError, OSError):
                # The child died before the command landed; the reader
                # observes EOF and goodbye stays unset — fall through to
                # the bounded wait and terminate below.
                pass

            try:
                await asyncio.wait_for(
                    self._goodbye_event.wait(), timeout=shutdown_timeout
                )
            except TimeoutError:
                self._logger.warning(
                    "bitchat backend did not reach goodbye within %ss; "
                    "sending SIGINT, then killing",
                    shutdown_timeout,
                )
                try:
                    process.terminate()
                    await asyncio.wait_for(process.wait(), timeout=2.0)
                except (TimeoutError, ProcessLookupError, OSError):
                    try:
                        process.kill()
                    except ProcessLookupError:
                        pass

        await self._finish_stop()

    async def _finish_stop(self) -> None:
        """Complete teardown: join the reader, reap the child, fail leftovers."""
        if self._reader_task is not None:
            self._reader_task.cancel()
            try:
                await self._reader_task
            except asyncio.CancelledError:
                pass
            self._reader_task = None
        process = self._process
        if process is not None and process.returncode is None:
            try:
                await asyncio.wait_for(process.wait(), timeout=5.0)
            except TimeoutError:
                try:
                    process.kill()
                except ProcessLookupError:
                    pass
        if process is not None:
            self._returncode = process.returncode
        self._started = False
        self._fail_pending_sends()
        for pending in self._pending.values():
            if pending.future.done() and not pending.future.cancelled():
                pending.future.exception()
        self._pending.clear()
        if self._on_exited is not None:
            self._on_exited(self._returncode)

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
                        f"(state so far: {'queued' if pending.queued else 'none'})",
                        transient=True,
                    )
                )

    # -- Commands -----------------------------------------------------------

    async def send_public(self, text: str) -> str:
        """Submit one ``send_public`` request and return its ``request_id``.

        The caller awaits the terminal result through :meth:`wait_send`.
        Raises :class:`BitchatSendError` when the transport is not running
        or the serialized line exceeds the backend's stdin bound — the
        same refusal the backend itself would apply, applied before the
        wire.
        """
        if not self.running:
            raise BitchatSendError("bitchat backend is not running", transient=True)
        process = self._process
        if process is None or process.stdin is None:
            raise BitchatSendError("backend stdin is unavailable", transient=True)
        self._next_request_id += 1
        request_id = f"medre-send-{self._next_request_id}"
        try:
            line = protocol.encode_send_public(request_id, text)
        except BitchatProtocolError as exc:
            raise BitchatSendError(str(exc), transient=False) from exc
        future: asyncio.Future[SendResult] = asyncio.get_running_loop().create_future()
        self._pending[request_id] = _PendingSend(request_id=request_id, future=future)
        try:
            process.stdin.write((line + "\n").encode("utf-8"))
            await process.stdin.drain()
        except asyncio.CancelledError:
            self._pending.pop(request_id, None)
            if future.done() and not future.cancelled():
                future.exception()
            else:
                future.cancel()
            raise
        except (BrokenPipeError, ConnectionResetError, OSError) as exc:
            self._pending.pop(request_id, None)
            if future.done() and not future.cancelled():
                future.exception()
            else:
                future.cancel()
            raise BitchatSendError(
                f"backend stdin refused the send: {exc}", transient=True
            ) from exc
        return request_id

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
                f"unknown send request {request_id!r}", transient=not self.running
            )
        pending.claimed = True
        try:
            return await asyncio.wait_for(
                asyncio.shield(pending.future), timeout=timeout
            )
        except TimeoutError:
            # A terminal frame may have resolved the future at the deadline.
            if pending.future.done():
                return pending.future.result()
            if not pending.queued:
                self._pending.pop(request_id, None)
                pending.future.cancel()
                raise BitchatSendError(
                    "backend did not acknowledge queue admission before the deadline",
                    transient=True,
                ) from None
            pending.claimed = False
            raise
        except asyncio.CancelledError:
            pending.claimed = False
            raise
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
                except (ValueError, OSError):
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
                self._dispatch(frame)
        finally:
            if not self._goodbye_event.is_set():
                self._goodbye_event.set()
            if self._process is not None and self._process.returncode is None:
                # The child ended; reap its status so returncode is honest.
                try:
                    code = await asyncio.wait_for(self._process.wait(), timeout=2.0)
                    self._returncode = code
                except TimeoutError:
                    pass
            # A compliant backend resolves pending sends with a terminal
            # ``uncertain`` result before ``goodbye``; anything still
            # pending at EOF failed honestly and its waiter must know.
            self._fail_pending_sends()

    def _record_protocol_error(self, detail: str) -> None:
        self._protocol_error_count += 1
        if self._on_protocol_error is not None:
            self._on_protocol_error(detail)

    def _dispatch(self, frame: ParsedBackendFrame) -> None:
        if isinstance(frame, HelloInfo):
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
        if not pending.claimed:
            self._pending.pop(error.request_id, None)
            pending.future.cancel()
            return
        if not pending.future.done():
            pending.future.set_exception(
                BitchatSendError(
                    f"backend refused the send: {error.reason or 'error'}",
                    transient=False,
                )
            )
