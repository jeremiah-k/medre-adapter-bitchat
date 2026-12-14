# Bitchat: the backend cannot outlive MEDRE and commanded stops report honestly

A clean shutdown logged `bitchat backend exit has no confirmed radio
release` as a WARNING, which operators read as a fault, and a MEDRE
process that crashed or was SIGKILLed left the spawned LitChat backend
running.

The exit report now distinguishes intent. A commanded stop whose goodbye
`radio_released` confirmation never arrived logs at info; the flag is set
only after the shutdown write drains, so a backend that dies while the
command is being delivered still reports as unexpected. An exit the
adapter did not command keeps the warning, reworded to `exited without
the shutdown command; radio release is unconfirmed`.

On Linux the configured argv is spawned through a small exec wrapper
(`backend_launcher.py`) that arms `prctl(PR_SET_PDEATHSIG, SIGTERM)`
with a `getppid` guard for the fork-to-prctl race, so a crashed or
SIGKILLed MEDRE takes the backend down with it. macOS and Windows have
no `prctl`: a graceful stop still terminates and reaps the backend on
every platform, but a SIGKILLed MEDRE can orphan it there, which
[docs/BACKEND.md](../../../BACKEND.md) documents instead of leaving silent.
Every POSIX child now leads its own process group, and cleanup
escalation gained a group-wide SIGTERM step between SIGINT and SIGKILL
for a backend that ignores interrupts.
