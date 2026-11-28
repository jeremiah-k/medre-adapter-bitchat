# Witchat backend pin

The `bitchat` adapter drives one Witchat headless public-mesh backend
subprocess (`witchat --headless-mesh`). The adapter performs no network
fetches for the backend: the operator supplies the binary through
`backend_command` in the adapter config, which defaults to the documented
local build location below.

## Tested revision

- **Repository:** Witchat (MIT), maintainer fork branch
  `feat/headless-public-mesh` on `jkfork`
- **Tested revision:** `f96e7366ca0e3d4c94a65e8815796942cf7bacfc`
- **History at that revision:** `c8dc5ad` fixes signature verification
  for compressed and fragmented sends (phone-originated long messages
  previously arrived `verified: false`; decode now keeps the
  originator's wire payload bytes for the signing preimage), and
  `f96e736` drops unused manifest entries. The backend workspace gates at
  this revision: 388 tests passed, 0 failed, `clippy -D warnings` clean.
- **Phase-1 phone gate:** two-way public text with a stock Android phone
  was proven at the earlier `7fcf711` revision; the two revisions above
  are radio-verification fixes on top of that proven path.

Report this revision with any adapter result that depends on the headless
interface. A backend that moves without re-verification invalidates the
send-evidence mapping below.

## Reproduce the binary

```bash
cd ~/dev/bitchat/witchat-headless
git checkout f96e7366ca0e3d4c94a65e8815796942cf7bacfc
cargo build --locked
# binary: target/debug/witchat
./target/debug/witchat --headless-mesh            # advertise + scan (both roles)
./target/debug/witchat --headless-mesh --no-advertise   # central-only
```

The adapter's default `backend_command` for
`connection_type="subprocess"` is
`/home/jeremiah/dev/bitchat/witchat-headless/target/debug/witchat
--headless-mesh`. Override it in the adapter config when the binary lives
elsewhere; never point it at a version whose revision you have not
recorded. `connection_type="fake"` ignores `backend_command` entirely and
runs the bundled deterministic fake backend
(`medre.adapters.bitchat.fake_backend`) — no Bluetooth, no hardware.

## Contract source of truth

The v1 newline-delimited JSON contract is documented in the pinned
checkout at `docs/HEADLESS.md`. The adapter's single wire-contract owner
is `src/medre/adapters/bitchat/protocol.py`; `transport.py` owns the
process lifecycle (spawn, bounded I/O, shutdown with `radio_released`
awaited), and the send-result mapping lives in `adapter.py`:

| Backend fact                                                        | Adapter behavior                                                                        |
| ------------------------------------------------------------------- | --------------------------------------------------------------------------------------- |
| `radio_state` `ready`                                               | adapter readiness: `healthy` when ready, `degraded` with the backend `reason` when not  |
| `message` `provenance=live`                                         | published inbound with the stable key as native ref                                     |
| `message` `provenance=gossip`                                       | not forwarded by default                                                                |
| `message` sender == own `hello` peer id                             | own echo, suppressed                                                                    |
| `send_result` `sent_local`                                          | completed local BLE handoff (`transport_handoff`, `local_transport`)                    |
| `send_result` `no_link`/`no_radio`/`overflow`/`partial`/`uncertain` | honest transient failure                                                                |
| `send_result` `too_large`/`invalid`                                 | permanent payload refusal                                                               |
| `send_result` `queued` only at the deliver budget                   | deferred contract with attempt provenance, terminal fact via `report_delivery_feedback` |
| `goodbye` `radio_released`                                          | clean shutdown; awaited, never SIGKILL first                                            |
