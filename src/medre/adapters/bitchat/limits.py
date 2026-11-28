"""Companion bounds for the Witchat headless public-mesh contract.

Values mirror the pinned backend's documented bounds (``docs/HEADLESS.md``
at the revision recorded in ``docs/BACKEND.md``). The adapter never raises
a backend bound deliberately: the renderer truncates within the public
body budget first, and the transport refuses a line that would exceed the
backend's stdin bound before submitting it.
"""

PUBLIC_TEXT_BYTES = 32768
"""Backend public text body bound (32 KiB); ``too_large`` beyond it."""

DEFAULT_CHANNEL = "#mesh"
"""The public mesh room this adapter serves."""

MAX_STDIN_LINE_BYTES = 65536
"""Backend stdin line bound (64 KiB); larger requests are refused with an
``error`` event, so the transport checks before writing."""

PROTOCOL_VERSION = 1
"""Headless public-mesh protocol version this adapter implements."""

FAKE_BACKEND_MODULE = "medre.adapters.bitchat.fake_backend"
"""Import path of the bundled deterministic fake backend process."""

DEFAULT_SUBPROCESS_BACKEND_COMMAND: tuple[str, ...] = (
    "/home/jeremiah/dev/bitchat/witchat-headless/target/debug/witchat",
    "--headless-mesh",
)
"""Documented default Witchat headless location and flags.

The adapter performs no network fetches for the backend. Operators
override the location through ``backend_command`` in the adapter config;
``docs/BACKEND.md`` records the tested revision and how to reproduce the
binary at this path.
"""
