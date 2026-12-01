"""bitchat adapter exception hierarchy.

All bitchat-specific errors inherit from :class:`BitchatError` so callers
can catch the entire family with a single ``except BitchatError`` clause.

Hierarchy::

    BitchatError
    ├── BitchatConnectionError — backend spawn / readiness failures
    ├── BitchatSendError       — send_public submission failures
    ├── BitchatProtocolError   — malformed or unexpected protocol frames
    └── BitchatCodecError      — encode / decode failures
"""

from __future__ import annotations


class BitchatError(Exception):
    """Base exception for all bitchat adapter errors."""


class BitchatConnectionError(BitchatError):
    """Backend process connection failure.

    ``transient=False`` denotes a configuration or missing-backend failure
    that another connection attempt cannot repair. Transport failures
    default to transient so an absent radio controller can recover without
    restarting MEDRE: the long-lived adapter starts degraded and retries.
    """

    transient: bool

    def __init__(self, *args: object, transient: bool = True) -> None:
        self.transient = transient
        super().__init__(*args)


class BitchatBackendMissingError(BitchatConnectionError):
    """The configured backend binary does not exist on this host.

    Permanent by definition: no retry can conjure the binary. The operator
    supplies the Witchat headless backend through adapter configuration;
    the adapter performs no network fetches for it.
    """

    def __init__(self, path: str) -> None:
        super().__init__(
            f"configured Witchat backend not found at {path!r}; build the "
            "pinned revision (see docs/BACKEND.md) or point backend_command "
            "at an existing binary",
            transient=False,
        )


class BitchatSendError(BitchatError):
    """Raised when a send_public submission fails.

    Parameters
    ----------
    transient:
        ``True`` (default) if the error may succeed on retry;
        ``False`` for permanent failures (not initialised, payload
        rejected by the backend, protocol misuse).
    """

    transient: bool

    def __init__(self, *args: object, transient: bool = True) -> None:
        self.transient = transient
        super().__init__(*args)


class BitchatProtocolError(BitchatError):
    """Raised when a backend frame violates the v1 contract."""


class BitchatCodecError(BitchatError):
    """Raised when encode or decode operations fail."""
