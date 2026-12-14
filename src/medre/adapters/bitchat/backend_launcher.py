"""Spawn argv adjustments that keep the backend from outliving MEDRE.

Only Linux spawns the configured argv through a tiny exec wrapper: the
wrapper arms the kernel's parent-death notification —
``prctl(PR_SET_PDEATHSIG, SIGTERM)`` — and then execs the backend in
the same process, so the PID the transport owns stays the backend's.
If MEDRE dies, by crash or SIGKILL, the kernel delivers SIGTERM to the
backend and a headless mesh cannot outlive its owner. The wrapper
closes the startup race where the parent dies before the death signal
is armed by verifying its parent is still the spawner, and refuses to
exec otherwise, stating the reason on stderr — which the transport
inherits wherever this wrapper wraps the spawn, so a refusal is
observable instead of a bare exit 1. Backend console stderr is still
discarded after exec; only wrapper diagnostics inherit stderr.

Every POSIX platform starts the child as a session and
process-group leader so cleanup escalation can terminate the whole
group.

macOS and Windows have no ``prctl``: the wrapper is skipped there, so a
SIGKILLed MEDRE can orphan the backend on both platforms. A graceful
stop still terminates and reaps the backend everywhere. That limitation
is documented, not silent.
"""

from __future__ import annotations

import sys

__all__ = [
    "child_leads_group",
    "spawn_argv",
    "spawns_parent_death_wrapper",
]

# Executed as `python -I -c <source> <expected-parent-pid> <backend argv...>`.
# Stdlib only, nothing on stdout (the child's stdout is the protocol
# channel), and it execs the backend in the same process so the PID the
# transport owns survives.
_WRAPPER_SOURCE = """\
import ctypes, os, sys

expected_parent = int(sys.argv[1])
backend = sys.argv[2:]
libc = ctypes.CDLL(None, use_errno=True)
# PR_SET_PDEATHSIG=1 with SIGTERM=15: the kernel kills this process if
# the parent thread that created it dies.
if libc.prctl(1, 15) != 0:
    print("bitchat backend wrapper cannot arm PR_SET_PDEATHSIG", file=sys.stderr)
    raise SystemExit(1)
if os.getppid() != expected_parent:
    # The parent died before the death signal was armed.
    print(
        "bitchat backend wrapper parent died before the death signal was armed",
        file=sys.stderr,
    )
    raise SystemExit(1)
# Keep a non-inheritable diagnostic descriptor through exec failure only.
# Backend output must not bypass MEDRE's structured protocol/log boundary.
try:
    diagnostic = os.dup(2)
except OSError:
    diagnostic = None
try:
    fd = os.open(os.devnull, os.O_WRONLY)
    try:
        if fd == 2:
            os.set_inheritable(2, True)
        else:
            os.dup2(fd, 2, inheritable=True)
    finally:
        if fd != 2:
            os.close(fd)
    os.execvp(backend[0], backend)
except OSError as exc:
    if diagnostic is not None:
        try:
            os.write(diagnostic, f"bitchat backend wrapper launch failed (errno={exc.errno})\\n".encode())
        except OSError:
            pass
    raise SystemExit(1)
finally:
    if diagnostic is not None:
        os.close(diagnostic)
"""


def spawns_parent_death_wrapper(platform: str = sys.platform) -> bool:
    """Whether the backend is spawned through the PDEATHSIG exec wrapper.

    Linux only; macOS and Windows spawn the backend directly.
    """
    return platform == "linux"


def child_leads_group(platform: str = sys.platform) -> bool:
    """Whether the spawned backend becomes its own process-group leader."""
    return platform != "win32"


def spawn_argv(
    command: list[str], parent_pid: int, platform: str = sys.platform
) -> list[str]:
    """The argv that spawns *command*, wrapped where the OS allows it.

    The wrapper validates its parent against *parent_pid* before it
    execs, so a parent that died mid-spawn cannot leave the backend
    running under init.
    """
    if not spawns_parent_death_wrapper(platform):
        return list(command)
    return [sys.executable, "-I", "-c", _WRAPPER_SOURCE, str(parent_pid), *command]
