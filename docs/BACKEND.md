# Witchat backend pin

The `bitchat` adapter drives one Witchat headless public-mesh backend
subprocess (`witchat --headless-mesh`). Build the tested source and set
`backend_command` in the adapter configuration.

The backend source lives on the maintainer fork while the headless public-mesh
work is in review upstream; nothing is merged into the upstream Witchat
repository yet. Build the pinned fork revision below.

## Tested revision

[Witchat `f96e736`](https://github.com/jeremiah-k/witchat/tree/f96e7366ca0e3d4c94a65e8815796942cf7bacfc)
passed two-way public text tests with the stock Android Bitchat app. A
728-character phone message reassembled byte-for-byte and its signature
was verified. Adapter tests using a real controller also exercised local
send results and radio release with an idle radio.

Use the full revision in qualification records.

## Build and configure

Build on a Linux host with BlueZ, the D-Bus development libraries and a
Rust toolchain. The account running MEDRE needs permission to use the
Bluetooth controller through BlueZ.

```bash
git clone https://github.com/jeremiah-k/witchat.git
cd witchat
git switch --detach f96e7366ca0e3d4c94a65e8815796942cf7bacfc
cargo build --locked --release --bin witchat
```

Set the command in the Bitchat adapter block. Use the absolute location of
the release binary as it appears to the MEDRE process.

```yaml
connection_type: subprocess
backend_command: [/opt/witchat/witchat, --headless-mesh]
```

Add `--no-advertise` to run in central-only mode. Use
`connection_type: fake` for the bundled test backend.

## Public files

Use the tested revision above for public text. To try public files, build
[Witchat `af47fa1`](https://github.com/jeremiah-k/witchat/tree/af47fa137f3c0e7ce8b58559d032cc91ba5e2c0c),
the development snapshot that implements file negotiation. Stock-client
file exchange and live Matrix-to-Bitchat delivery are pending qualification
on this revision.

From the cloned Witchat checkout:

```bash
git switch --detach af47fa137f3c0e7ce8b58559d032cc91ba5e2c0c
cargo build --locked --release --bin witchat
```

Use the file-capable release binary in the adapter configuration:

```yaml
connection_type: subprocess
backend_command:
  [/opt/witchat/witchat, --headless-mesh, --headless-public-files]
```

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

The v1 newline-delimited JSON contract is documented in `docs/HEADLESS.md`
at the selected backend revision. The file extension is documented only
in the file-capable checkout above. The adapter's single wire-contract owner
is `src/medre/adapters/bitchat/protocol.py`; `transport.py` owns the
process lifecycle and owns cleanup even when process creation completes after
the caller's stop deadline. It waits for command pipe capacity before writing
a send and uses Witchat's result frames as admission and handoff evidence.
The renderer accounts for both UTF-8 body size and JSON escaping. The
send-result mapping lives in `adapter.py`:

| Backend fact                                                                                         | Adapter behavior                                                                        |
| ---------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------- |
| `radio_state` `ready`                                                                                | adapter readiness: `healthy` when ready, `degraded` with the backend `reason` when not  |
| `radio_state` `links` / `neighbors`                                                                  | non-negative counts, alongside the separate `link_ids` list                             |
| `message` `provenance=live`                                                                          | published inbound with the stable key as native ref                                     |
| `message` `provenance=gossip`                                                                        | not forwarded by default                                                                |
| `message` sender == own `hello` peer id                                                              | own echo, suppressed                                                                    |
| `send_result` `sent_local`                                                                           | completed local BLE handoff (`transport_handoff`, `local_transport`)                    |
| `send_result` `no_link`/`no_radio`/`overflow`                                                        | transient failure                                                                       |
| `send_result` `partial`/`uncertain`, or a submitted command with no terminal or queue acknowledgment | unconfirmed handoff, inspect the mesh before replay                                     |
| `send_result` `too_large`/`invalid`                                                                  | permanent payload refusal                                                               |
| `send_result` `queued` only at the deliver budget                                                    | deferred contract with attempt provenance, terminal fact via `report_delivery_feedback` |
| `goodbye` `radio_released`                                                                           | local ownership released, with OS link census reported separately                       |

Delivery requires a MEDRE attempt identity and feedback sink before submission.
`sends_deferred_finalized` counts only feedback with a confirmed MEDRE commit.
Guarded rejections and unconfirmed writes have separate counters. When MEDRE
provides checkpoint storage, the adapter persists deferred and cancelled sends'
terminal evidence before reporting it. It retries explicitly unconfirmed
feedback during operation and after restart. The journal holds up to 64 sends
or retained outcomes. At capacity, the adapter refuses further submissions
until space is available. A pending outcome for the same outbox item also
blocks another native submission. A legacy MEDRE sink can return without an
acknowledgement. The adapter preserves that callback contract without counting
the result as a confirmed commit. Feedback never triggers a BLE send. On shutdown, the journal attempts a final
checkpoint within the remaining stop budget, without waiting for feedback
reporting. If that checkpoint cannot settle, the same adapter instance retains
ownership and refuses to replace the journal on restart until it is safe to do
so. An unavailable checkpoint store still leaves a process-crash window.

Bitchat Android 2.2.0 applies a default per-sender public message budget of
1,200 characters that refills at 20 characters per second. Allow the budget to
refill between long messages and verify the text on the phone as well as the
local handoff result. [Android spam filter defaults](https://github.com/permissionlesstech/bitchat-android/blob/v2.2.0/app/src/main/java/com/bitchat/android/spam/SpamFilterConfig.kt)

The message key's sender and timestamp must agree with the corresponding
message fields before the adapter uses the key for attribution or deduplication.

### Cancellation and connection census

After a command is submitted, cancellation is not evidence that nothing was
transmitted. The adapter preserves an already observed local handoff and
otherwise attempts to commit exact-attempt terminal uncertainty before
propagating cancellation. A crash before the checkpoint commits can still
lose that observation. The optional version-1 `os_held_links_known` field describes
the completeness of the scoped OS observation, separately from local
`radio_released`; absent values are unknown.
