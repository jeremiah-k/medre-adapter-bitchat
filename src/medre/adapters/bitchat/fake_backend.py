"""Deterministic in-repo fake backend for the Witchat headless contract.

This process implements the same v1 newline-delimited JSON contract as
``witchat --headless-mesh`` over stdin/stdout, with no Bluetooth and no
hardware: every adapter test that does not opt into the real-binary tier
runs against this fake subprocess. It is a *backend* fake — the real
:class:`~medre.adapters.bitchat.adapter.BitchatAdapter` spawns it through
the same transport that would drive the real binary, so the adapter's
protocol handling, readiness mapping, dedup, echo suppression, and send
mapping are exercised end to end.

Run as a module: ``python -I -m medre.adapters.bitchat.fake_backend``.

Deterministic test control
--------------------------
Positional/flag configuration (never environment-dependent):

``--peer-id HEX``            node peer id hex (default ``aa`` * 8 hex chars)
``--nickname NAME``          node nickname (default ``fake-node``)
``--radio-unready REASON``   first radio_state reports ``ready=false``
``--send-state STATE``       terminal send_result state for admitted
                             sends (default ``sent_local``; the closed
                             vocabulary also carries no_link, no_radio,
                             overflow, too_large, invalid, partial,
                             uncertain)
``--send-delay-ms N``        delay between the immediate ``queued`` line
                             and the terminal result (default 0)
``--echo-sends``             after a ``sent_local`` result, echo the sent
                             text back as a ``message`` from the node's
                             own peer id (own-echo simulation)
``--ignore-interrupt``       ignore SIGINT so tests can exercise the
                             adapter's group-termination escalation
``--ignore-shutdown``        ignore the ``shutdown`` command so tests can
                             exercise a commanded stop without a goodbye

Fake-only control frames on stdin (unknown to the real backend by
design; the adapter never emits them):

``fake_emit``                emit one ``message`` frame; missing ``key``
                             and ``timestamp_ms`` are computed
                             deterministically (SHA-256 of the body)
``fake_radio_state``         emit one ``radio_state`` frame synthesized
                             from ``ready``/``reason``/``advertising``
``fake_exit``                emit ``goodbye`` (reason ``requested``) and
                             exit with ``code``

Contract conformance the fake keeps: every line carries ``"v": 1``;
``hello`` first; ``goodbye`` last with ``radio_released``; oversized
stdin lines and unknown types get ``error`` events; a send that entered
the lane carries its stable key through its terminal result; empty
bodies and over-32-KiB bodies are refused exactly like the real backend;
more than 16 in-flight sends report ``overflow``.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import signal
import sys
import threading
import time
from typing import Any

from medre.adapters.bitchat.errors import BitchatProtocolError
from medre.adapters.bitchat.limits import MAX_FILE_STDIN_LINE_BYTES, PUBLIC_FILE_BYTES
from medre.adapters.bitchat.protocol import validate_file_metadata

PROTOCOL_VERSION = 1
PUBLIC_BODY_BYTES = 32768
MAX_STDIN_LINE_BYTES = 65536
MAX_IN_FLIGHT_SENDS = 16
DEFAULT_PEER_ID = "aa" * 8
TERMINAL_SEND_STATES = (
    "sent_local",
    "partial",
    "uncertain",
    "no_link",
    "no_radio",
    "overflow",
    "too_large",
    "invalid",
)
FAKE_CONTROL_TYPES = ("fake_emit", "fake_radio_state", "fake_exit")
FAKE_APP_VERSION = "fake-witchat-0.1.0"


class FakeBackend:
    """Blocking, deterministic implementation of the v1 contract."""

    def __init__(
        self,
        *,
        peer_id: str,
        nickname: str,
        radio_ready: bool,
        radio_reason: str,
        send_state: str,
        send_delay_ms: int,
        echo_sends: bool,
        ignore_shutdown: bool = False,
        public_files: bool = False,
        stdin: Any = sys.stdin,
        stdout: Any = sys.stdout,
    ) -> None:
        self.peer_id = peer_id
        self.nickname = nickname
        self.radio_ready = radio_ready
        self.radio_reason = radio_reason
        self.send_state = send_state
        self.send_delay_ms = send_delay_ms
        self.echo_sends = echo_sends
        self.ignore_shutdown = ignore_shutdown
        self.public_files = public_files
        self._stdin = stdin
        self._stdout = stdout
        self._lock = threading.Lock()
        self._in_flight: dict[str, tuple[threading.Timer, str]] = {}
        self._sends_seen = 0
        self._goodbye_sent = False
        self.exit_code: int | None = None

    # -- Output helpers -----------------------------------------------------

    def emit(self, payload: dict[str, Any]) -> None:
        payload.setdefault("v", PROTOCOL_VERSION)
        self._stdout.write(json.dumps(payload, ensure_ascii=False) + "\n")
        self._stdout.flush()

    def emit_hello(self) -> None:
        self.emit(
            {
                "type": "hello",
                "protocol": PROTOCOL_VERSION,
                "app_version": FAKE_APP_VERSION,
                "node": {"peer_id": self.peer_id, "nickname": self.nickname},
                "identity": "/dev/null",
                "advertise": True,
                "public_file_max_bytes": (
                    PUBLIC_FILE_BYTES if self.public_files else None
                ),
            }
        )

    def emit_radio_state(
        self,
        *,
        ready: bool | None = None,
        reason: str | None = None,
        advertising: bool | None = None,
    ) -> None:
        if ready is None:
            ready = self.radio_ready
        if reason is None:
            reason = self.radio_reason if not ready else "fake radio idle"
        self.emit(
            {
                "type": "radio_state",
                "ready": ready,
                "reason": reason,
                "advertising": True if advertising is None else advertising,
                "advertising_error": None,
                "links": int(ready),
                "link_ids": ["fake-link-1"] if ready else [],
                "neighbors": 0,
                "stats": {
                    "frames_in": 0,
                    "messages_in": 0,
                    "relay_scheduled": 0,
                    "relay_cancelled": 0,
                    "dedup_drops": 0,
                    "channel_lagged": 0,
                    "sends_admitted": self._sends_seen,
                    "sends_sent_local": 0,
                    "sends_partial": 0,
                    "sends_uncertain": 0,
                    "sends_no_link": 0,
                    "sends_refused": 0,
                    "outbound_drops": 0,
                },
            }
        )

    def emit_goodbye(
        self, reason: str, radio_released: bool = True, *, abandon: bool = False
    ) -> None:
        if self._goodbye_sent:
            return
        self._goodbye_sent = True
        for request_id, (timer, key) in self._in_flight.items():
            timer.cancel()
            if not abandon:
                self.emit(
                    {
                        "type": "send_result",
                        "request_id": request_id,
                        "state": "uncertain",
                        "key": key,
                    }
                )
        self._in_flight.clear()
        self.emit(
            {
                "type": "goodbye",
                "reason": reason,
                "radio_released": radio_released,
                "os_held_links": [],
            }
        )

    def emit_error(self, reason: str, request_id: str | None = None) -> None:
        payload: dict[str, Any] = {"type": "error", "reason": reason}
        if request_id is not None:
            payload["request_id"] = request_id
        self.emit(payload)

    # -- Message keys -------------------------------------------------------

    def stable_key(self, sender: str, timestamp_ms: int, text: str) -> str:
        digest = hashlib.sha256(text.encode("utf-8")).hexdigest()
        return f"bitchat.pub.v1:{sender}:{timestamp_ms}:{digest}"

    # -- Frame handling -----------------------------------------------------

    def handle_line(self, line: str) -> None:
        limit = MAX_FILE_STDIN_LINE_BYTES if self.public_files else MAX_STDIN_LINE_BYTES
        if len(line.encode("utf-8", "replace")) > limit:
            self.emit_error("line_too_large")
            return
        try:
            raw = json.loads(line)
        except (ValueError, RecursionError):
            self.emit_error("malformed_json")
            return
        if not isinstance(raw, dict):
            self.emit_error("not_an_object")
            return
        if type(raw.get("v")) is not int or raw["v"] != PROTOCOL_VERSION:
            self.emit_error("unsupported_version")
            return
        frame_type = raw.get("type")

        if frame_type == "send_public":
            self.handle_send_public(raw)
        elif frame_type == "send_public_file" and self.public_files:
            self.handle_send_public(raw, file=True)
        elif frame_type == "fake_emit_file" and self.public_files:
            self.emit({**raw, "type": "file"})
        elif frame_type == "radio_state":
            self.emit_radio_state()
        elif frame_type == "shutdown":
            if not self.ignore_shutdown:
                self.emit_goodbye("requested", radio_released=True)
                self.exit_code = 0
        elif frame_type == "fake_emit":
            self.handle_fake_emit(raw)
        elif frame_type == "fake_radio_state":
            self.emit_radio_state(
                ready=bool(raw.get("ready", self.radio_ready)),
                reason=(
                    raw.get("reason") if isinstance(raw.get("reason"), str) else None
                ),
                advertising=(
                    bool(raw["advertising"])
                    if isinstance(raw.get("advertising"), bool)
                    else None
                ),
            )
        elif frame_type == "fake_exit":
            self.emit_goodbye("requested", radio_released=True, abandon=True)
            code = raw.get("code")
            self.exit_code = code if isinstance(code, int) else 0
        else:
            self.emit_error("unknown_type")

    def handle_send_public(self, raw: dict[str, Any], *, file: bool = False) -> None:
        request_id = raw.get("request_id")
        if not isinstance(request_id, str) or not request_id:
            self.emit_error("missing_request_id")
            return
        if request_id in self._in_flight:
            # The contract: reusing an active ID returns an error and
            # leaves the original request active.
            self.emit_error("request_id_in_use", request_id=request_id)
            return
        if file:
            try:
                validate_file_metadata(raw.get("filename"), raw.get("mime_type"))
            except BitchatProtocolError:
                self.emit(
                    {
                        "type": "send_result",
                        "request_id": request_id,
                        "state": "invalid",
                    }
                )
                return
        text = raw.get("data_b64" if file else "text")
        if not isinstance(text, str):
            self.emit_error("invalid_text", request_id=request_id)
            return
        if not text:
            self.emit(
                {
                    "type": "send_result",
                    "request_id": request_id,
                    "state": "invalid",
                }
            )
            return
        try:
            data = (
                base64.b64decode(text, validate=True) if file else text.encode("utf-8")
            )
        except ValueError:
            self.emit_error("invalid_text", request_id=request_id)
            return
        if not data or len(data) > (PUBLIC_FILE_BYTES if file else PUBLIC_BODY_BYTES):
            self.emit(
                {
                    "type": "send_result",
                    "request_id": request_id,
                    "state": "too_large",
                }
            )
            return
        if len(self._in_flight) >= MAX_IN_FLIGHT_SENDS:
            self.emit(
                {
                    "type": "send_result",
                    "request_id": request_id,
                    "state": "overflow",
                }
            )
            return

        if self.send_state in ("invalid", "too_large", "overflow"):
            self.emit(
                {
                    "type": "send_result",
                    "request_id": request_id,
                    "state": self.send_state,
                }
            )
            return

        self._sends_seen += 1
        timestamp_ms = int(time.time() * 1000)
        if file:
            digest = hashlib.sha256(data).hexdigest()
            key = f"bitchat.file.v1:{self.peer_id}:{timestamp_ms}:{digest}"
            echo = {
                "type": "file",
                "data_b64": text,
                "kind": "file",
                "filename": raw.get("filename"),
                "mime_type": raw.get("mime_type"),
            }
        else:
            key = self.stable_key(self.peer_id, timestamp_ms, text)
            echo = {"type": "message", "text": text}
        self.emit({"type": "send_result", "request_id": request_id, "state": "queued"})
        if self.send_delay_ms == 0:
            self.emit_terminal(request_id, echo, key, timestamp_ms)
            return
        timer = threading.Timer(
            self.send_delay_ms / 1000.0,
            self.finish_delayed,
            args=(request_id, echo, key, timestamp_ms),
        )
        timer.daemon = True
        self._in_flight[request_id] = (timer, key)
        timer.start()

    def finish_delayed(
        self, request_id: str, echo: dict[str, Any], key: str, timestamp_ms: int
    ) -> None:
        with self._lock:
            if request_id in self._in_flight:
                try:
                    self.emit_terminal(request_id, echo, key, timestamp_ms)
                except OSError:
                    # The controller no longer consumes terminal output.
                    pass

    def emit_terminal(
        self, request_id: str, echo: dict[str, Any], key: str, timestamp_ms: int
    ) -> None:
        state = self.send_state
        result: dict[str, Any] = {
            "type": "send_result",
            "request_id": request_id,
            "state": state,
        }
        if state == "sent_local":
            result["key"] = key
            result["links"] = ["fake-link-1"]
        elif state == "partial":
            result["key"] = key
            result["links_per_frame"] = [["fake-link-1"], ["fake-link-1"]]
        elif state in ("no_link", "no_radio", "uncertain"):
            result["key"] = key
        self._in_flight.pop(request_id, None)
        self.emit(result)
        if state == "sent_local" and self.echo_sends:
            self.emit(
                {
                    **echo,
                    "key": key,
                    "peer_id": self.peer_id,
                    "display_name": self.nickname,
                    "timestamp_ms": timestamp_ms,
                    "provenance": "live",
                    "verified": True,
                    "ingress": "in:FF",
                    "hops_left": 7,
                }
            )

    def handle_fake_emit(self, raw: dict[str, Any]) -> None:
        text = raw.get("text")
        if not isinstance(text, str):
            self.emit_error("fake_emit_requires_text")
            return
        try:
            text.encode("utf-8")
        except UnicodeEncodeError:
            self.emit_error("invalid_text")
            return
        peer_id = raw.get("peer_id")
        if not isinstance(peer_id, str) or not peer_id:
            peer_id = "bb" * 8
        timestamp_ms = raw.get("timestamp_ms")
        if not isinstance(timestamp_ms, int) or isinstance(timestamp_ms, bool):
            timestamp_ms = int(time.time() * 1000)
        key = raw.get("key")
        if not isinstance(key, str) or not key:
            key = self.stable_key(peer_id, timestamp_ms, text)
        provenance = raw.get("provenance")
        if provenance not in ("live", "gossip"):
            provenance = "live"
        verified = raw.get("verified")
        if not isinstance(verified, bool):
            verified = None
        display_name = raw.get("display_name")
        payload: dict[str, Any] = {
            "type": "message",
            "key": key,
            "peer_id": peer_id,
            "display_name": (
                display_name if isinstance(display_name, str) else f"peer-{peer_id[:4]}"
            ),
            "timestamp_ms": timestamp_ms,
            "text": text,
            "provenance": provenance,
            "verified": verified,
            "ingress": (
                raw["ingress"] if isinstance(raw.get("ingress"), str) else "in:AA"
            ),
            "hops_left": (
                raw["hops_left"]
                if isinstance(raw.get("hops_left"), int)
                and not isinstance(raw.get("hops_left"), bool)
                else 7
            ),
        }
        self.emit(payload)

    # -- Main loop ----------------------------------------------------------

    def run(self) -> int:
        self.emit_hello()
        self.emit_radio_state()
        try:
            for line in self._stdin:
                line = line.rstrip("\n").rstrip("\r")
                if not line:
                    continue
                with self._lock:
                    self.handle_line(line)
                    if self.exit_code is not None:
                        break
            else:
                # stdin EOF without an explicit shutdown command.
                with self._lock:
                    self.emit_goodbye("eof", radio_released=True)
                    self.exit_code = 0
        except (BrokenPipeError, OSError):
            # stdout died; exit without pretending the radio was released.
            return 4
        if self.exit_code is None:
            self.exit_code = 0
        return self.exit_code


def _parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Deterministic fake Witchat headless backend (test-only)"
    )
    parser.add_argument("--peer-id", default=DEFAULT_PEER_ID)
    parser.add_argument("--nickname", default="fake-node")
    parser.add_argument(
        "--radio-unready",
        metavar="REASON",
        help="report ready=false with this reason on the first radio_state",
    )
    parser.add_argument(
        "--send-state",
        choices=TERMINAL_SEND_STATES,
        default="sent_local",
    )
    parser.add_argument("--send-delay-ms", type=int, default=0)
    parser.add_argument("--headless-public-files", action="store_true")
    parser.add_argument(
        "--echo-sends",
        action="store_true",
        help="echo sent_local text back as a message from the node itself",
    )
    parser.add_argument(
        "--ignore-interrupt",
        action="store_true",
        help="ignore SIGINT so tests can exercise group termination",
    )
    parser.add_argument(
        "--ignore-shutdown",
        action="store_true",
        help="ignore the shutdown command so tests can exercise escalation",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    if args.ignore_interrupt:
        signal.signal(signal.SIGINT, signal.SIG_IGN)
    backend = FakeBackend(
        peer_id=args.peer_id,
        nickname=args.nickname,
        radio_ready=args.radio_unready is None,
        radio_reason=args.radio_unready or "",
        send_state=args.send_state,
        send_delay_ms=args.send_delay_ms,
        echo_sends=args.echo_sends,
        ignore_shutdown=args.ignore_shutdown,
        public_files=args.headless_public_files,
    )
    return backend.run()


if __name__ == "__main__":
    sys.exit(main())
