# MEDRE Bitchat adapter

Bring nearby Bitchat users into a chat room or radio conversation through
[MEDRE](https://github.com/jeremiah-k/medre). The adapter uses a local Witchat
process to exchange text with phones in Bluetooth range. A route can carry
messages between Bitchat's public `#mesh` and, for example, a Matrix room.

## Status: work in progress

This adapter is a work in progress. It depends on the Witchat headless
backend, whose public-mesh work is in review on the maintainer fork; nothing
is merged into the upstream Witchat repository yet. The instructions below
target the pinned fork revision and stay subject to change until that backend
work lands. Do not rely on this adapter for an unattended bridge before the
backend is merged and the adapter is requalified against the merged revision.

## Set up a bridge

Use a Linux host with BlueZ, a Bluetooth controller, and Python 3.11 or later.
Install MEDRE, `medre-adapter-bitchat`, and your other adapter into one Python
environment:

```bash
python -m pip install medre medre-adapter-bitchat
```

Or with [uv](https://docs.astral.sh/uv/getting-started/installation/):

```bash
uv tool install medre
medre adapters install bitchat
```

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

## What to expect

Messages forwarded into Bitchat are public to nearby mesh participants. Give
the route only conversations you intend to share. The released adapter
carries public text. Private messages, files, and internet relays are
outside its scope.

MEDRE forwards live observations and uses the backend's native message
key to identify repeats across restarts. The adapter filters its own echo
and skips messages replayed from mesh history. A completed local Bluetooth
handoff means the frames crossed the local writer. Check the receiving app
to confirm delivery.

## Backend

Build the compatible [Witchat](https://github.com/BarefootJoey/witchat)
backend from the revision in the [backend guide](docs/BACKEND.md).
The adapter uses the binary you supply in `backend_command`. The guide
also describes the protocol and stock Bitchat phone tests.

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
