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
import time
from typing import Any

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
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.process.returncode is not None:
                raise AssertionError(
                    f"fake backend exited early with {self.process.returncode}"
                )
            line = await self.readline()
            if line is not None and line.get("type") == frame_type:
                return line
        raise TimeoutError(f"no {frame_type} frame within {timeout}s")

    # -- Convenience controls -------------------------------------------------

    async def emit_message(self, **kwargs: Any) -> None:
        """Ask the backend to emit one ``message`` frame."""
        await self.send(make_message_payload(**kwargs))

    async def shutdown(self) -> int | None:
        """Send the contract ``shutdown`` command, drain output, wait exit."""
        if self.process.returncode is None:
            try:
                await self.send({"v": 1, "type": "shutdown"})
            except (BrokenPipeError, ConnectionResetError, OSError):
                pass
        try:
            await asyncio.wait_for(self.process.wait(), timeout=5)
        except asyncio.TimeoutError:
            self.process.kill()
            await self.process.wait()
        await self.drain_remaining()
        return self.process.returncode

    async def drain_remaining(self) -> None:
        """Read whatever frames remain until EOF after the child exits."""
        assert self.process.stdout is not None
        while True:
            try:
                raw = await asyncio.wait_for(
                    self.process.stdout.readline(), timeout=0.2
                )
            except asyncio.TimeoutError:
                break
            if not raw:
                break
            self.lines.append(json.loads(raw.decode("utf-8")))

    async def aclose(self) -> None:
        """Async teardown: shutdown through the contract, then force."""
        await self.shutdown()
        # asyncio Process pipes are torn down with the process; a
        # StreamReader has no close() and needs none here.
