# Bitchat: an early backend exit shows the refusal reason and the exit status

When the Linux parent-death wrapper refused to arm (`prctl` blocked by a
hardened-container seccomp policy), the refusal reason went to a stderr
that the spawn path sent to DEVNULL, so `start()` reported a bare
transient `backend exited before hello` and a permanently broken
environment was retried forever with no diagnostic.

Where the wrapper wraps the spawn (Linux), the child now inherits
MEDRE's stderr until exec, so the refusal reason is observable; the
wrapper then redirects stderr to `/dev/null` before `execvp`, keeping
backend console output behind MEDRE's structured boundary on every
platform. A duplicate of stderr kept private across the exec window
turns an exec failure into `launch failed (errno=N)`; the command name
and arguments never reach stderr. Without the wrapper (macOS, Windows)
stderr is discarded at spawn as before.

The start-failure message now carries the observed exit status —
`backend exited before hello (exit=N)`, reported after a brief reap
grace so a status landing after the reader's EOF is not lost; a
handshake that ends with no status observed reports `exit status
unknown`. A wrapper refusal and an ordinary early crash are
indistinguishable by exit code (both a bare 1), so the failure stays
transient and the diagnosis rides the visible stderr reason.
