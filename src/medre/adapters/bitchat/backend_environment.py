"""Explicit runtime environment handed to the backend child process.

The headless backend is a native binary that needs a small session
context, not the MEDRE process environment: MEDRE's documented way to
carry runtime settings and secrets is the environment
(``MEDRE_ADAPTER__<TOKEN>__<FIELD>``), so an inherited environment would
hand every other configured transport's tokens to the Bluetooth binary.

The allowlist is sized to what the backend records about itself:

- Linux and macOS: ``PATH``, ``HOME``, ``USER``, ``LOGNAME``, ``LANG``
  and ``LC_*``, ``TMPDIR``, the XDG base directories,
  ``XDG_RUNTIME_DIR``, ``DBUS_SESSION_BUS_ADDRESS``. The backend
  resolves its data directory and node identity from the environment:
  ``XDG_DATA_HOME`` if absolute, falling back to ``$HOME/.local/share``
  (its ``app_dirs`` module at the pinned revision). The session bus
  address keeps the optional Secret Service wrapping of the identity
  file working; BlueZ itself is reached on the system bus at its
  well-known socket path.
- Windows: ``SYSTEMROOT``, ``SYSTEMDRIVE``, ``PATH``, ``PATHEXT``,
  ``TEMP``, ``TMP``, ``USERPROFILE``, ``APPDATA``, ``LOCALAPPDATA``
  (the system and profile context a native Windows child needs; the
  backend locates its data through the Known Folder API).

Nothing named like a MEDRE setting or a credential passes: names
starting with ``MEDRE_``, ``AWS_`` or ``PYTHON``, names ending with
``_TOKEN``, ``_SECRET``, ``_KEY`` or ``_PASSWORD``, and proxy settings
are dropped even if a future allowlist entry collides with one.
"""

from __future__ import annotations

from collections.abc import Mapping

__all__ = ["backend_environment"]

_POSIX_KEYS = frozenset(
    {
        "PATH",
        "HOME",
        "USER",
        "LOGNAME",
        "LANG",
        "TMPDIR",
        "XDG_CONFIG_HOME",
        "XDG_DATA_HOME",
        "XDG_STATE_HOME",
        "XDG_CACHE_HOME",
        "XDG_RUNTIME_DIR",
        "DBUS_SESSION_BUS_ADDRESS",
    }
)

_WINDOWS_KEYS = frozenset(
    {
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
)

_SECRET_SHAPED_PREFIXES = ("MEDRE_", "AWS_", "PYTHON")
_SECRET_SHAPED_SUFFIXES = ("_TOKEN", "_SECRET", "_KEY", "_PASSWORD")


def backend_environment(platform: str, parent: Mapping[str, str]) -> dict[str, str]:
    """Build the child's environment from *parent* for *platform*.

    *platform* is a :data:`sys.platform` string; ``win32`` selects the
    Windows allowlist, every other value the POSIX allowlist. Locale
    variables beyond ``LANG`` pass with the POSIX set through the
    ``LC_*`` prefix.
    """
    allowlist = _WINDOWS_KEYS if platform == "win32" else _POSIX_KEYS
    selected: dict[str, str] = {}
    for name, value in parent.items():
        upper = name.upper()
        if upper not in allowlist and not (
            allowlist is _POSIX_KEYS and upper.startswith("LC_")
        ):
            continue
        if (
            upper.startswith(_SECRET_SHAPED_PREFIXES)
            or upper.endswith(_SECRET_SHAPED_SUFFIXES)
            or "PROXY" in upper
        ):
            continue
        selected[name] = value
    return selected
