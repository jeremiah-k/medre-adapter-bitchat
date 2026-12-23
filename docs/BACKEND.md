# LitChat backend

> **Temporary backend:** LitChat is a temporary fork of
> [Witchat](https://github.com/BarefootJoey/witchat) used to expose the
> headless interface this adapter needs. We are working to add native Witchat
> support; see
> [Exploring a Headless Interface for Witchat](https://github.com/BarefootJoey/witchat/discussions/10).
> This guide will be updated for the native interface when it is available.

The `bitchat` adapter drives one LitChat headless public-mesh backend
subprocess (`litchat --headless-mesh`). Install the release binary and set
`backend_command` in the adapter configuration.

## Install and configure

LitChat 0.2.0 ships portable archives on its
[release page](https://github.com/jeremiah-k/witchat/releases/tag/litchat-v0.2.0):
`litchat-0.2.0-linux-x86_64.tar.gz` and `litchat-0.2.0-windows-x86_64.zip`,
with `SHA256SUMS.txt` beside them. Each archive holds the binary, its
`.sha256`, a provenance file, `LICENSE`, and `THIRD-PARTY-NOTICES.txt`.
Verify the archive against `SHA256SUMS.txt` before running anything from
it. On Linux, run these commands from the download directory:

```bash
archive=litchat-0.2.0-linux-x86_64.tar.gz
grep -F "  $archive" SHA256SUMS.txt | sha256sum --check - &&
  mkdir litchat-0.2.0 &&
  tar -xzf "$archive" -C litchat-0.2.0 &&
  (cd litchat-0.2.0 && sha256sum --check litchat.sha256)
```

Place the binary where the MEDRE process can execute it and set the command
in the Bitchat adapter block. Use the absolute location of the release
binary as it appears to the MEDRE process.

```yaml
connection_type: subprocess
backend_command: [/opt/litchat/litchat, --headless-mesh]
```

Add `--no-advertise` to run in central-only mode. Use
`connection_type: fake` for the bundled test backend.

The Linux archive requires x86-64 and glibc 2.39 or later. The account
running MEDRE needs access to the Bluetooth controller through BlueZ. The
[Linux notes](https://github.com/jeremiah-k/witchat/blob/litchat-v0.2.0/docs/LINUX.md)
cover the setup. LitChat keeps its own data, logs, and radio lock and
starts with a new node identity. Stop Witchat and other LitChat modes on
the same Bluetooth controller before running the backend.

### Backend process environment

The backend child starts with an explicit environment.

- On Linux and macOS it receives `PATH`, `HOME`, `USER`, `LOGNAME`, `LANG`,
  `LC_ALL`, named POSIX and GNU locale categories, `TMPDIR`, the XDG base
  directories, `XDG_RUNTIME_DIR`, and `DBUS_SESSION_BUS_ADDRESS`. Other names
  starting with `LC_` stay in the parent.
- On Windows it receives the system and profile variables (`SYSTEMROOT`,
  `SYSTEMDRIVE`, `PATH`, `PATHEXT`, `TEMP`, `TMP`, `USERPROFILE`, `APPDATA`,
  `LOCALAPPDATA`).
- These keep BlueZ on the system bus, the session keyring, and the backend's
  own data directory (`$XDG_DATA_HOME` or `~/.local/share/litchat`) working.

MEDRE's own settings and secrets are not passed: the adapter reads its
configuration itself and never forwards environment names such as
`MEDRE_ADAPTER__*` or credential variables to the backend.

## Qualification record

[Witchat `f96e736`](https://github.com/jeremiah-k/witchat/tree/f96e7366ca0e3d4c94a65e8815796942cf7bacfc)
passed two-way public text tests with the stock Android Bitchat app. A
728-character phone message reassembled byte-for-byte and its signature
was verified. Adapter tests using a real controller also exercised local
send results and radio release with an idle radio. Hardware qualification
for LitChat 0.2.0 is pending.

## Public files

Public files require an adapter build that consumes the backend's negotiated
file limit. Adapter releases from 0.3.2 relay public files; 0.3.1 relays
public text only. With a file-capable adapter build, add
`--headless-public-files` to `backend_command`:

```yaml
connection_type: subprocess
backend_command:
  [/opt/litchat/litchat, --headless-mesh, --headless-public-files]
```

File negotiation was implemented on the Witchat development snapshot
[Witchat `af47fa1`](https://github.com/jeremiah-k/witchat/tree/af47fa137f3c0e7ce8b58559d032cc91ba5e2c0c);
LitChat 0.2.0 includes that implementation. Stock-client file exchange
and live Matrix-to-Bitchat delivery are pending qualification on the
LitChat release.

The hello frame advertises the supported byte ceiling. Enable MEDRE's
`attachments.enabled` to retain and deliver content. The public mesh can carry
signed files up to the advertised bound when a link can complete the full
transfer. Verify delivery at the recipient. The first hello fixes the node
identity and file limit for the lifetime of the backend process.

The adapter admits file metadata and bytes together through core. Rendered
work contains a reference that is usable only for the owning event. A
captioned file requires a caption-capable route. The Bitchat wire command
uses the original safe filename and has no field for author captions.

## Contract source of truth

The v1 newline-delimited JSON contract is documented in
[docs/HEADLESS.md](https://github.com/jeremiah-k/witchat/blob/litchat-v0.2.0/docs/HEADLESS.md)
for LitChat 0.2.0, including the opt-in public file extension. The
adapter's single wire-contract owner is
`src/medre/adapters/bitchat/protocol.py`; `transport.py` owns the process
lifecycle and owns cleanup even when process creation completes after the
caller's stop deadline. It waits for command pipe capacity before writing a
send and uses LitChat's result frames as admission and handoff evidence.

Only Linux guarantees the backend cannot outlive MEDRE: there it is spawned
through a parent-death exec wrapper (`prctl(PR_SET_PDEATHSIG, SIGTERM)`).
Every POSIX child leads its own process group, so cleanup escalates through
SIGINT, a group-wide SIGTERM, and a group-wide SIGKILL, and a graceful stop
terminates and reaps the backend on every platform. macOS and Windows have no
`prctl`: a SIGKILLed MEDRE can orphan the backend there.

An exit the adapter did not command logs a warning; a commanded stop whose
`goodbye` `radio_released` confirmation never arrived logs at info, because
the stop itself was intentional. The renderer accounts for both UTF-8 body
size and JSON escaping.

The send-result mapping lives in `adapter.py`:

| Backend fact                                                                                         | Adapter behavior                                                                                        |
| ---------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------- |
| `radio_state` `ready`                                                                                | adapter readiness: `healthy` when ready, `degraded` with the backend `reason` when not                  |
| `radio_state` `links` / `neighbors`                                                                  | non-negative counts, alongside the separate `link_ids` list                                             |
| `message` `provenance=live`                                                                          | published inbound with the stable key as native ref                                                     |
| `message` `provenance=gossip`                                                                        | not forwarded by default                                                                                |
| `message` sender == own `hello` peer id                                                              | own echo, suppressed                                                                                    |
| text `message` `verified=false`                                                                      | not bridged: the backend's authorship check ran and failed, counted under `authorship_failures_ignored` |
| text `message` `verified=null`                                                                       | bridged: the backend had no verified peer key; attribution presents the unknown verification            |
| `file` `verified` not `true`                                                                         | not bridged (files always require a passed authorship check)                                            |
| `send_result` `sent_local`                                                                           | completed local BLE handoff (`transport_handoff`, `local_transport`)                                    |
| `send_result` `no_link`/`no_radio`/`overflow`                                                        | transient failure                                                                                       |
| `send_result` `partial`/`uncertain`, or a submitted command with no terminal or queue acknowledgment | unconfirmed handoff, inspect the mesh before replay                                                     |
| `send_result` `too_large`/`invalid`                                                                  | permanent payload refusal                                                                               |
| `send_result` `queued` only at the deliver budget                                                    | deferred contract with attempt provenance, terminal fact via `report_delivery_feedback`                 |
| `goodbye` `radio_released`                                                                           | local ownership released, with OS link census reported separately                                       |

Delivery requires a MEDRE attempt identity and feedback sink before
submission. `sends_deferred_finalized` counts only feedback with a confirmed
MEDRE commit. Guarded rejections and unconfirmed writes have separate
counters.

When MEDRE provides checkpoint storage, the adapter persists deferred and
cancelled sends' terminal evidence before reporting it. It retries explicitly
unconfirmed feedback during operation and after restart.

The journal holds up to 64 sends or retained outcomes. At capacity, the
adapter refuses further submissions until space is available. A pending
outcome for the same outbox item also blocks another native submission.

A legacy MEDRE sink can return without an acknowledgement. The adapter
preserves that callback contract without counting the result as a confirmed
commit.

Feedback never triggers a BLE send.

On shutdown, the journal attempts a final checkpoint within the remaining
stop budget, without waiting for feedback reporting. If that checkpoint
cannot settle, the same adapter instance retains ownership and refuses to
replace the journal on restart until it is safe to do so. An unavailable
checkpoint store still leaves a process-crash window.

Bitchat Android 2.2.0 hides any single public message above 1,200 code points
from one sender. The per-sender token bucket never holds more than its
1,200-token capacity, so waiting does not admit an oversized message; the
20-code-points-per-second refill only builds budget between messages. Split
long texts across messages, counting the adapter's relay prefix toward the
limit, and verify the text on the phone as well as the local handoff
result. [Android spam filter defaults](https://github.com/permissionlesstech/bitchat-android/blob/v2.2.0/app/src/main/java/com/bitchat/android/spam/SpamFilterConfig.kt)

The message key's sender and timestamp must agree with the corresponding
message fields before the adapter uses the key for attribution or
deduplication.

Public text follows the backend's authorship evidence: a text message whose
`verified` is `false` is refused before the native key is reserved for
deduplication, so the same key is still admitted if it arrives again with a
passed check; a text message with `verified` absent (no verified peer key for
the sender) is bridged and the attribution layer presents that unknown
verification without turning it into a trust claim.

A present `verified` value of another JSON type violates the record contract:
the parser refuses the whole record and the transport counts it as a protocol
error, like any other malformed line. Files keep requiring a passed check.

### Cancellation and connection census

After a command is submitted, cancellation is not evidence that nothing was
transmitted. The adapter preserves an already observed local handoff and
otherwise attempts to commit exact-attempt terminal uncertainty before
propagating cancellation. A crash before the checkpoint commits can still
lose that observation. The optional version-1 `os_held_links_known` field describes
the completeness of the scoped OS observation, separately from local
`radio_released`; absent values are unknown.

For the physical Android lane, see [LitChat Android qualification](ANDROID-QUALIFICATION.md).
