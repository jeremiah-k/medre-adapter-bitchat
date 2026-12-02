"""bitchat adapter configuration.

:class:`BitchatConfig` is a frozen dataclass holding all settings required
to run one Witchat headless public-mesh backend subprocess. Use
:meth:`BitchatConfig.validate` to verify the configuration before passing
it to :class:`~medre.adapters.bitchat.adapter.BitchatAdapter`.

The backend is a local subprocess speaking the versioned newline-delimited
JSON contract documented in the pinned Witchat checkout
(``docs/HEADLESS.md`` at the revision recorded in ``docs/BACKEND.md``).
The adapter performs no network fetches for the backend: the operator
supplies the binary through ``backend_command`` (``connection_type=
"subprocess"``), which defaults to the documented local Witchat build
location. ``connection_type="fake"`` spawns the bundled deterministic
in-repo fake backend instead — no Bluetooth, no hardware, used by every
default test run.

Validation rules
----------------
- ``adapter_id`` must be non-empty.
- ``connection_type`` must be ``"fake"`` or ``"subprocess"``.
- Subprocess mode requires ``backend_command`` as a non-empty argv list.
  Fake mode uses the bundled backend.
- ``channel`` must be a non-empty string; it names the single public mesh
  room this adapter serves (default ``"#mesh"``).
- ``max_text_bytes`` must be a positive integer (``bool`` rejected
  explicitly) and never exceeds the backend's 32 KiB public-body bound.
- ``startup_timeout_seconds``, ``send_result_timeout_seconds`` and
  ``shutdown_timeout_seconds`` must be finite numbers greater than zero.
- ``max_pending_ingress_callbacks`` must be a positive integer (``bool``
  and non-positive values rejected explicitly).
- ``node_config`` is an opaque dict for future node-specific settings. It
  must not contain keys named ``"private_key"``, ``"secret"``, or
  ``"password"``.
- ``origin_label`` and ``relay_prefix`` follow the shared family relay
  prefix contract.
"""

from __future__ import annotations

import math
import sys
from dataclasses import dataclass, field
from typing import Literal, Self

from medre.core.rendering.attribution import (
    TRUNCATABLE_RELAY_LABELS,
    validate_relay_prefix,
)

from medre.adapters.bitchat.limits import (
    DEFAULT_CHANNEL,
    FAKE_BACKEND_MODULE,
    PUBLIC_TEXT_BYTES,
)
from medre.config.adapters.bitchat_errors import BitchatConfigError

__all__ = ["BitchatConfig"]


# Keys that must never appear in node_config — secrets belong in a vault.
_FORBIDDEN_SECRET_KEYS = frozenset({"private_key", "secret", "password"})


@dataclass(frozen=True)
class BitchatConfig:
    """Immutable configuration for one Witchat headless backend connection.

    Attributes
    ----------
    adapter_id:
        Unique identifier for this adapter instance.
    connection_type:
        Backend selection. ``"fake"`` (default) spawns the bundled
        deterministic fake backend process, which speaks the same v1
        newline-delimited JSON contract without Bluetooth or hardware.
        ``"subprocess"`` spawns the operator-supplied Witchat headless
        binary through ``backend_command``.
    backend_command:
        Explicit argv used to spawn the backend when *connection_type* is
        ``"subprocess"``. The adapter uses the supplied argv directly.
        Fake mode always uses the bundled backend.
    channel:
        The single public mesh room this adapter serves. The Witchat
        headless interface carries public broadcast text; MEDRE addresses
        it as one channel. Default ``"#mesh"``.
    max_text_bytes:
        Application-text budget for outbound public text. The backend
        rejects bodies above its 32 KiB bound with ``too_large``; the
        renderer truncates within this budget first. Default is the
        backend bound.
    startup_timeout_seconds:
        Bounded wait for the backend ``hello`` line and the first
        ``radio_state`` observation after spawn.
    send_result_timeout_seconds:
        Bounded wait inside :meth:`~medre.adapters.bitchat.adapter.BitchatAdapter.deliver`
        for one terminal ``send_result``. When only ``queued`` admission is
        observed when the budget expires, the delivery is reported through
        MEDRE's deferred contract (attempt provenance required) instead of
        blocking the pipeline.
    shutdown_timeout_seconds:
        Bounded wait for the backend ``goodbye`` with ``radio_released``
        after the ``shutdown`` command.
    max_pending_ingress_callbacks:
        Producer-side bound on inbound publication tasks scheduled from the
        transport's reader loop. When the bound is reached a message is
        refused without admission (no task, no dedup key), reported as
        producer pressure with the ``"callback_capacity"`` reason, and left
        retryable — a repeated delivery of the same native key is
        re-admitted once capacity frees.
    origin_label:
        Platform-neutral source label for relay prefixes. Default ``""``
        (no label).
    relay_prefix:
        Relay prefix control for outbound text. Unset (``None``, the
        default) selects the renderer-composed cross-transport attribution
        (``[{origin_code}] {sender}/{origin_label}: ``). An explicit empty
        string disables attribution. Any other string is a strict custom
        template prepended to outbound text before byte-budget truncation.
    identity:
        Optional expected node nickname for operator display. The backend
        reports its own identity on ``hello``; this value never overrides
        the reported peer identity.
    node_config:
        Opaque dict for future node-specific settings. Must not contain
        secret/private-key fields.
    """

    adapter_id: str
    connection_type: Literal["fake", "subprocess"] = "fake"
    backend_command: list[str] | None = None
    channel: str = DEFAULT_CHANNEL
    max_text_bytes: int = PUBLIC_TEXT_BYTES
    startup_timeout_seconds: float = 10.0
    send_result_timeout_seconds: float = 10.0
    shutdown_timeout_seconds: float = 5.0
    max_pending_ingress_callbacks: int = 100
    origin_label: str = ""
    relay_prefix: str | None = None
    identity: str | None = None
    node_config: dict[str, object] = field(default_factory=dict)

    def validate(self) -> Self:
        """Validate the configuration and return *self* for chaining.

        Raises
        ------
        BitchatConfigError
            If any required field is missing or malformed.
        """
        if not self.adapter_id:
            raise BitchatConfigError("adapter_id must be non-empty")
        if self.connection_type not in ("fake", "subprocess"):
            raise BitchatConfigError(
                f"connection_type must be 'fake' or 'subprocess', "
                f"got {self.connection_type!r}"
            )
        if self.connection_type == "subprocess" and self.backend_command is None:
            raise BitchatConfigError(
                "backend_command is required for connection_type 'subprocess'"
            )
        if self.backend_command is not None:
            if self.connection_type == "fake":
                raise BitchatConfigError(
                    "backend_command applies only to connection_type "
                    "'subprocess'; the fake selection always runs the "
                    "bundled in-repo backend"
                )
            if not isinstance(self.backend_command, list) or not self.backend_command:
                raise BitchatConfigError(
                    "backend_command must be a non-empty list of strings"
                )
            for part in self.backend_command:
                if not isinstance(part, str) or not part:
                    raise BitchatConfigError(
                        "backend_command entries must be non-empty strings"
                    )

        if isinstance(self.channel, bool) or not isinstance(self.channel, str):
            raise BitchatConfigError(
                f"channel must be a str, got {type(self.channel).__name__}"
            )
        if not self.channel.strip():
            raise BitchatConfigError("channel must be non-empty")

        if isinstance(self.max_text_bytes, bool):
            raise BitchatConfigError("max_text_bytes must be an int, got bool")
        if not isinstance(self.max_text_bytes, int):
            raise BitchatConfigError(
                f"max_text_bytes must be an int, got "
                f"{type(self.max_text_bytes).__name__}"
            )
        if self.max_text_bytes < 1:
            raise BitchatConfigError(
                f"max_text_bytes must be >= 1, got {self.max_text_bytes}"
            )
        if self.max_text_bytes > PUBLIC_TEXT_BYTES:
            raise BitchatConfigError(
                f"max_text_bytes must not exceed the backend public-body "
                f"bound of {PUBLIC_TEXT_BYTES} bytes, got {self.max_text_bytes}"
            )

        for name in (
            "startup_timeout_seconds",
            "send_result_timeout_seconds",
            "shutdown_timeout_seconds",
        ):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise BitchatConfigError(
                    f"{name} must be a number, got {type(value).__name__}"
                )
            if not math.isfinite(value):
                raise BitchatConfigError(f"{name} must be finite")
            if value <= 0:
                raise BitchatConfigError(f"{name} must be > 0, got {value}")

        if type(self.max_pending_ingress_callbacks) is not int:
            raise BitchatConfigError(
                "max_pending_ingress_callbacks must be an int, got "
                f"{type(self.max_pending_ingress_callbacks).__name__}"
            )
        if self.max_pending_ingress_callbacks < 1:
            raise BitchatConfigError(
                "max_pending_ingress_callbacks must be >= 1, got "
                f"{self.max_pending_ingress_callbacks}"
            )

        if isinstance(self.origin_label, bool) or not isinstance(
            self.origin_label, str
        ):
            raise BitchatConfigError(
                f"origin_label must be a str, got {type(self.origin_label).__name__}"
            )

        if isinstance(self.relay_prefix, bool):
            raise BitchatConfigError("relay_prefix must be a str or None, got bool")
        if self.relay_prefix is not None and not isinstance(self.relay_prefix, str):
            raise BitchatConfigError(
                f"relay_prefix must be a str or None, "
                f"got {type(self.relay_prefix).__name__}"
            )

        if self.identity is not None:
            if not isinstance(self.identity, str) or not self.identity:
                raise BitchatConfigError(
                    "identity must be a non-empty string when provided"
                )

        if not isinstance(self.node_config, dict):
            raise BitchatConfigError("node_config must be a mapping")
        _forbidden = _FORBIDDEN_SECRET_KEYS & self.node_config.keys()
        if _forbidden:
            raise BitchatConfigError(
                f"node_config must not contain secret keys: "
                f"{', '.join(sorted(_forbidden))}. "
                f"Provision secrets through a secure channel, not config metadata."
            )

        try:
            validate_relay_prefix(
                self.relay_prefix, truncatable=TRUNCATABLE_RELAY_LABELS
            )
        except ValueError as exc:
            raise BitchatConfigError(str(exc)) from exc
        return self

    def effective_backend_command(self) -> list[str]:
        """Return the argv that spawns this configuration's backend.

        ``"fake"`` always returns the bundled in-repo fake backend,
        launched isolated (``-I``) from the installed package. Both spawn
        forms run the backend as a plain child process — no shell, no
        network fetch.
        """
        if self.connection_type == "fake":
            return [sys.executable, "-I", "-m", FAKE_BACKEND_MODULE]
        if self.backend_command is None:
            raise BitchatConfigError(
                "backend_command is required for connection_type 'subprocess'"
            )
        return list(self.backend_command)
