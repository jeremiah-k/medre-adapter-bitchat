"""Deterministic fake backend harness for adapter tests.

Two usage modes:

- *Standalone*: :class:`FakeBackendProcess` spawns the bundled fake
  backend and gives the test a line-oriented API on both directions, for
  transport-level protocol tests.
- *Adapter-owned*: :func:`backend_argv` builds the argv the real
  :class:`~medre.adapters.bitchat.adapter.BitchatAdapter` spawns through
  its own transport (the spawn path under test). The adapter owns that
  child's stdout; tests observe behavior through the adapter surface and
  inject nothing into it.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import sys
from typing import Any

from medre.adapters.bitchat.limits import MAX_STDOUT_LINE_BYTES

FAKE_BACKEND_MODULE = "medre.adapters.bitchat.fake_backend"


def backend_argv(**options: Any) -> list[str]:
    """Build the argv that spawns the bundled fake backend with options.

    The same argv shape the adapter's ``connection_type="fake"`` builds,
    plus the deterministic test options. Relies on the installed editable
    package (the prescribed dev flow), so the child needs no environment
    crafting.
    """
    argv: list[str] = [sys.executable, "-I", "-m", FAKE_BACKEND_MODULE]
    if "peer_id" in options:
        argv += ["--peer-id", str(options.pop("peer_id"))]
    if "nickname" in options:
        argv += ["--nickname", str(options.pop("nickname"))]
    if "radio_unready" in options:
        argv += ["--radio-unready", str(options.pop("radio_unready"))]
    if "send_state" in options:
        argv += ["--send-state", str(options.pop("send_state"))]
    if "send_delay_ms" in options:
        argv += ["--send-delay-ms", str(options.pop("send_delay_ms"))]
    if options.pop("echo_sends", False):
        argv += ["--echo-sends"]
    if options.pop("ignore_interrupt", False):
        argv += ["--ignore-interrupt"]
    if options.pop("ignore_shutdown", False):
        argv += ["--ignore-shutdown"]
    if options.pop("public_files", False):
        argv += ["--headless-public-files"]
    if options:
        raise TypeError(f"unknown backend options: {sorted(options)}")
    return argv


def make_message_payload(
    *,
    text: str,
    peer_id: str = "bb" * 8,
    timestamp_ms: int = 1700000000000,
    provenance: str = "live",
    verified: bool | None = True,
    display_name: str | None = "remote-peer",
    key: str | None = None,
    ingress: str = "in:AA",
) -> dict[str, Any]:
    """Build one ``fake_emit`` control payload with a deterministic key."""
    if key is None:
        digest = hashlib.sha256(text.encode("utf-8")).hexdigest()
        key = f"bitchat.pub.v1:{peer_id}:{timestamp_ms}:{digest}"
    payload: dict[str, Any] = {
        "v": 1,
        "type": "fake_emit",
        "key": key,
        "peer_id": peer_id,
        "timestamp_ms": timestamp_ms,
        "text": text,
        "provenance": provenance,
        "verified": verified,
        "ingress": ingress,
    }
    if display_name is not None:
        payload["display_name"] = display_name
    return payload


class FakeBackendProcess:
    """One running fake backend subprocess with a line-oriented test API."""

    def __init__(self, process: asyncio.subprocess.Process, argv: list[str]) -> None:
        self.process = process
        self.argv = argv
        self.lines: list[dict[str, Any]] = []

    @classmethod
    async def spawn(cls, **options: Any) -> "FakeBackendProcess":
        argv = backend_argv(**options)
        process = await asyncio.create_subprocess_exec(
            *argv,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL,
            limit=MAX_STDOUT_LINE_BYTES,
        )
        return cls(process, argv)

    # -- Line I/O -----------------------------------------------------------

    async def send(self, payload: dict[str, Any]) -> None:
        assert self.process.stdin is not None
        self.process.stdin.write(
            (json.dumps(payload, ensure_ascii=False) + "\n").encode("utf-8")
        )
        await self.process.stdin.drain()

    async def readline(self) -> dict[str, Any] | None:
        assert self.process.stdout is not None
        raw = await self.process.stdout.readline()
        if not raw:
            return None
        payload = json.loads(raw.decode("utf-8"))
        self.lines.append(payload)
        return payload

    async def wait_for(self, frame_type: str, timeout: float = 5.0) -> dict[str, Any]:
        """Read frames until one of *frame_type* arrives (bounded)."""
        try:
            async with asyncio.timeout(timeout):
                while (line := await self.readline()) is not None:
                    if line.get("type") == frame_type:
                        return line
        except TimeoutError as exc:
            raise TimeoutError(f"no {frame_type} frame within {timeout}s") from exc
        raise AssertionError(f"fake backend exited before {frame_type}")

    # -- Convenience controls -------------------------------------------------

    async def emit_message(self, **kwargs: Any) -> None:
        """Ask the backend to emit one ``message`` frame."""
        await self.send(make_message_payload(**kwargs))

    async def shutdown(self) -> int | None:
        """Send the contract ``shutdown`` command, drain output, wait exit."""
        drain = asyncio.create_task(self._drain_to_eof())
        try:
            if self.process.returncode is None:
                try:
                    async with asyncio.timeout(5):
                        await self.send({"v": 1, "type": "shutdown"})
                        await self.process.wait()
                except OSError:
                    await asyncio.wait_for(self.process.wait(), timeout=1)
        except TimeoutError:
            if self.process.returncode is None:
                self.process.kill()
            await asyncio.wait_for(self.process.wait(), timeout=1)
        finally:
            async with asyncio.timeout(1):
                await drain
        return self.process.returncode

    async def _drain_to_eof(self) -> None:
        while await self.readline() is not None:
            pass

    async def drain_remaining(self) -> None:
        """Read whatever complete frames remain after the child exits."""
        async with asyncio.timeout(1):
            await self._drain_to_eof()

    async def aclose(self) -> None:
        """Async teardown: shutdown through the contract, then force."""
        await self.shutdown()
        # asyncio Process pipes are torn down with the process; a
        # StreamReader has no close() and needs none here.
