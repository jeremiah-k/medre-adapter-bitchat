# medre-adapter-bitchat

The Bitchat adapter for MEDRE: public `#mesh` text over the Witchat
headless public-mesh interface. The adapter spawns the Witchat backend
as a local subprocess, speaks its versioned newline-delimited JSON
contract on stdin/stdout, and owns nothing about the Bitchat protocol or
the Bluetooth stack — radio fixes and the headless interface belong to
the Witchat workspace.

## What this adapter does

- **Public `#mesh` text, explicit routes.** The adapter serves exactly
  one public mesh room (`#mesh` by default) and bridges text both ways
  through configured MEDRE routes.
- **Native IDs for dedup.** The backend's stable message key
  (`bitchat.pub.v1:<sender>:<timestamp_ms>:<sha256(body)>`) is used
  verbatim for the canonical event. The adapter reserves in-flight
  publications and caches 1,024 completed keys. MEDRE storage owns
  deduplication across adapter restarts.
- **Gossip history stays out of live forwarding.** Messages with
  `provenance: gossip` (replay markers) are not forwarded by default; a
  config flag may enable this later and none is built now.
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

The default suite covers the adapter, configuration, and MEDRE routes with a
deterministic subprocess backend. The real-backend test tier checks the
separately built Witchat binary.
Subprocess tests use a bundled deterministic fake backend (`medre.adapters.bitchat.fake_backend`)
that speaks the same v1 contract with no Bluetooth and no hardware.
Supplementary tests that spawn the real pinned binary live behind the
`bitchat_real` marker and skip cleanly when the binary is absent or the
radio controller is busy; they are never required for green.

## Development

```bash
.trunk/trunk check --fix --all
.trunk/trunk check --all --no-fix --ci
```

Adapter tests run against a MEDRE source checkout and its locked uv
development environment; see [CONTRIBUTING.md](CONTRIBUTING.md).
