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

MAX_STDOUT_LINE_BYTES = 256 * 1024
"""Reader bound allowing a 32 KiB body at six JSON bytes per character
plus its frame metadata, or a 96 KiB base64-encoded file."""

PUBLIC_FILE_BYTES = 96 * 1024
"""Maximum public file body accepted by this protocol implementation."""

MAX_FILE_STDIN_LINE_BYTES = 256 * 1024
"""Command line bound for the opt-in file extension."""

PROTOCOL_VERSION = 1
"""Headless public-mesh protocol version this adapter implements."""

FAKE_BACKEND_MODULE = "medre.adapters.bitchat.fake_backend"
"""Import path of the bundled deterministic fake backend process."""
