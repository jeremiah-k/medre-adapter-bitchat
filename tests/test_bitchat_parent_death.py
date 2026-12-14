"""The spawned backend cannot outlive MEDRE's process (Linux).

``spawn_argv`` wraps the configured command in a tiny exec stub that
arms ``prctl(PR_SET_PDEATHSIG, SIGTERM)`` before execing the backend,
with a ``getppid`` guard for the fork-to-prctl race. The probe test
SIGKILLs a real parent and asserts the child follows it. Tests that
need the wrapper are skipped where the kernel call does not exist;
those platforms keep the documented graceful-stop behavior.
"""

from __future__ import annotations

import asyncio
import os
import sys
from pathlib import Path

import pytest
from medre_bitchat_tests.helpers.async_utils import wait_until

from medre.adapters.bitchat.backend_launcher import (
    child_leads_group,
    spawn_argv,
    spawns_parent_death_wrapper,
)

requires_wrapper = pytest.mark.skipif(
    not spawns_parent_death_wrapper(),
    reason="PR_SET_PDEATHSIG exec wrapper is Linux-only",
)

# Linux pid_max is at most 2**22, so no real getppid() returns this.
_UNREACHABLE_PARENT_PID = 2**22

_SLEEP_FOREVER = [
    sys.executable,
    "-I",
    "-c",
    "import time\nwhile True:\n    time.sleep(0.05)",
]


def test_spawn_argv_and_group_leadership_are_platform_gated():
    command = [r"C:\litchat.exe", "--headless-mesh"]
    assert spawn_argv(command, parent_pid=1, platform="win32") == command
    assert spawns_parent_death_wrapper("win32") is False
    assert child_leads_group("win32") is False
    assert child_leads_group("linux") is True
    assert child_leads_group("darwin") is True


@requires_wrapper
def test_spawn_argv_wraps_the_backend_for_parent_death():
    argv = spawn_argv(["litchat", "--headless-mesh"], parent_pid=os.getpid())
    assert argv[0] == sys.executable
    assert argv[1] == "-I"
    assert str(os.getpid()) in argv
    assert argv[-2:] == ["litchat", "--headless-mesh"]
    assert any("PDEATHSIG" in part for part in argv)


@requires_wrapper
async def test_wrapper_refuses_to_exec_without_its_expected_parent():
    argv = spawn_argv(
        [sys.executable, "-I", "-c", "print('must not run')"],
        parent_pid=_UNREACHABLE_PARENT_PID,
    )
    process = await asyncio.create_subprocess_exec(
        *argv,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
    )
    returncode = await asyncio.wait_for(process.wait(), timeout=10)
    assert returncode == 1
    assert process.stdout is not None
    assert await process.stdout.read() == b""


@requires_wrapper
async def test_backend_child_dies_when_the_parent_process_is_sigkilled():
    probe = (
        Path(__file__).parent
        / "medre_bitchat_tests"
        / "helpers"
        / "parent_death_probe.py"
    )
    import medre.adapters.bitchat.backend_launcher

    src_root = (
        Path(medre.adapters.bitchat.backend_launcher.__file__).resolve().parents[3]
    )
    tests_root = Path(__file__).parent
    env = {
        **os.environ,
        "PYTHONPATH": os.pathsep.join((str(src_root), str(tests_root))),
    }
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        str(probe),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env=env,
    )
    assert process.stdout is not None
    raw = await asyncio.wait_for(process.stdout.readline(), timeout=10)
    if not raw:
        stderr = await process.stderr.read() if process.stderr else b""
        pytest.fail(f"probe died before reporting the child pid: {stderr!r}")
    child_pid = int(raw)
    # SIGKILL the probe: the operational shape of a SIGKILLed MEDRE.
    process.kill()
    await asyncio.wait_for(process.wait(), timeout=5)

    def _dead() -> bool:
        try:
            stat = Path(f"/proc/{child_pid}/stat").read_text(encoding="ascii")
        except (FileNotFoundError, ProcessLookupError):
            return True
        # State Z is dead but not yet reaped by its new parent: it cannot
        # run, so the no-outlive guarantee already holds.
        return stat.rpartition(")")[2].strip().startswith("Z")

    assert await wait_until(
        _dead, timeout=5.0
    ), f"backend child {child_pid} outlived its SIGKILLed parent"
