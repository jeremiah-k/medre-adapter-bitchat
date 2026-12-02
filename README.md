# medre-adapter-bitchat

Bridge public Bitchat `#mesh` text to another MEDRE adapter. MEDRE starts a
local Witchat process to talk to nearby phones over Bluetooth.

## Set up a bridge

Use a Linux host with BlueZ and a Bluetooth controller. Install MEDRE, the
Bitchat adapter wheel, and your other adapter into one Python environment.
Follow the [Witchat build instructions](docs/BACKEND.md#build-and-configure)
for the tested backend revision.

Prepare the other connection using its [transport setup guide](https://github.com/jeremiah-k/medre/blob/main/docs/ops/transport-setup/README.md).
Add this connection under its existing `adapters` section in your private
configuration. Use the absolute path to the Witchat binary.

```yaml
adapters:
  bitchat:
    nearby:
      connection_type: subprocess
      backend_command: [/opt/witchat/witchat, --headless-mesh]
```

Use the route builder to connect `nearby` and `#mesh` to the desired room,
chat, or channel on the other adapter.

```sh
medre config bridge --config connections.yaml --output bridge.yaml
medre config check --config bridge.yaml
medre routes plan --config bridge.yaml
medre run --config bridge.yaml
```

Send a short test message each way and check the receiving app. The adapter
connects to the public mesh in Bluetooth range. Use test messages suitable
for nearby peers to read.

## What this adapter does

- **Public `#mesh` text, explicit routes.** The adapter serves exactly
  one public mesh room (`#mesh` by default) and bridges text both ways
  through configured MEDRE routes.
- **Native IDs for dedup.** The backend's stable message key
  (`bitchat.pub.v1:<sender>:<timestamp_ms>:<sha256(body)>`) is used
  verbatim for the canonical event. The adapter reserves in-flight
  publications and caches 1,024 completed keys. MEDRE storage owns
  deduplication across adapter restarts.
- **Gossip history stays out of live forwarding.** The adapter uses live
  observations for routing and skips replayed mesh history.
- **Own echoes are suppressed.** The node's own sends echo back through
  the mesh; the adapter suppresses them by the reported node identity so
  a send can never be relayed back out.
- **Honest send evidence.** `sent_local` (completed local BLE handoff)
  is the only completed-handoff claim. `no_link`, `no_radio`,
  `overflow`, `partial`, and `uncertain` are honest failures;
  `too_large` and `invalid` are permanent payload refusals; a send still
  `queued` at the deliver budget uses MEDRE's deferred contract with
  attempt provenance and later feedback.

WAN relay integration, private sessions, files, and generic Nostr are
out of scope for this adapter.

The renderer rejects empty public text and any send whose byte or frame budget
would remove the entire body after attribution.

## Backend

Witchat (MIT, <https://github.com/BarefootJoey/witchat>), pinned and
tested at revision `f96e7366ca0e3d4c94a65e8815796942cf7bacfc` on the
maintainer fork's `feat/headless-public-mesh` branch — see
[docs/BACKEND.md](docs/BACKEND.md) for the revision history, the
reproduction steps, and the contract mapping. The adapter performs no
network fetches for the backend: the operator supplies the binary path
via `backend_command`.
Stock Bitchat phones remain the reference clients for interoperability
qualification.

## Testing without hardware

The default suite tests configuration, MEDRE routes, and the subprocess
protocol with a deterministic fake backend. The opt-in `bitchat_real` tier
exercises a separately built Witchat binary and an idle Bluetooth controller.

## Development

```bash
.trunk/trunk check --fix --all
.trunk/trunk check --all --no-fix --ci
```

Adapter tests run against a MEDRE source checkout and its locked uv
development environment; see [CONTRIBUTING.md](CONTRIBUTING.md).
