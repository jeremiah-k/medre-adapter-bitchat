# Bitchat: the backend child starts with an explicit environment

The Bitchat adapter spawned the LitChat backend without an `env`
argument, so the child inherited the whole MEDRE process environment.
MEDRE's documented way to carry runtime settings and secrets is the
environment (`MEDRE_ADAPTER__<TOKEN>__<FIELD>`), so tokens of every
other configured transport reached the Bluetooth binary.

The spawn path now builds the child's environment from a small
allowlist: on Linux and macOS the session and data context (`PATH`,
`HOME`, `USER`, `LOGNAME`, `LANG`, named locale settings, `TMPDIR`, the XDG base
directories, `XDG_RUNTIME_DIR`, `DBUS_SESSION_BUS_ADDRESS`); on Windows
the system and profile variables. The list keeps BlueZ access, the
session keyring, and the backend's own data directory working, and
drops every other name, including MEDRE settings, credential-shaped
variables, proxy settings, and interpreter variables the native binary
does not read.
