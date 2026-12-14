"""Spawn a long-lived child through the transport's spawn argv, then hang.

The lifetime test SIGKILLs this probe — the same operational shape as a
SIGKILLed MEDRE — and asserts the spawned child cannot outlive it. The
child's PID is printed on stdout before the probe blocks forever.
"""

from __future__ import annotations

import asyncio
import os
import sys

from medre.adapters.bitchat import backend_launcher

_CHILD = [sys.executable, "-I", "-c", "import time\nwhile True:\n    time.sleep(0.05)"]


async def main() -> None:
    child_argv = backend_launcher.spawn_argv(_CHILD, parent_pid=os.getpid())
    process = await asyncio.create_subprocess_exec(
        *child_argv,
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.DEVNULL,
        start_new_session=backend_launcher.child_leads_group(),
    )
    print(process.pid, flush=True)
    await asyncio.Event().wait()  # Killed by the test, never returns.


asyncio.run(main())
