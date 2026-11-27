# medre-adapter-bitchat

The Bitchat adapter for MEDRE. This repository is a deliberate seed: it
carries the shared family tooling and no adapter code yet.

## Phase gate

Adapter code lands here only after the Witchat backend clears three gates in
its own workspace:

1. The pinned Witchat revision builds and passes
   `cargo test --locked --workspace` on Linux.
2. The Linux radio is qualified for public text in both roles: Linux as BLE
   central, then Linux as advertised peripheral accepting a reference-client
   connection.
3. The opt-in headless public-mesh interface reports live ingress, and a
   send demonstrates a completed local BLE handoff — with honest no-peer,
   partial and shutdown states.

Until those gates clear, this repository stays essentially empty on purpose.
The adapter then pins the tested Witchat revision and implements `bitchat`
against the headless interface, starting with public `#mesh` text.

## Backend

Witchat (MIT, <https://github.com/BarefootJoey/witchat>), pinned at
`905f17d322752554e077a5a0e774555c38417e50` (v0.1.0). Radio fixes and the
headless public-mesh interface live in Witchat, not here. Stock Bitchat
phones remain the reference clients for interoperability qualification.

## Development

The shared Trunk quality gate is the only tooling active in this seed:

```bash
.trunk/trunk check --fix --all
.trunk/trunk check --all --no-fix --ci
```

See [CONTRIBUTING.md](CONTRIBUTING.md) for the workflow and the phase gate.
