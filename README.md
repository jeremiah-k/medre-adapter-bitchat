# MEDRE Bitchat adapter

Bring nearby Bitchat users into a chat room or radio conversation through
[MEDRE](https://github.com/jeremiah-k/medre). The adapter uses a local LitChat
process to exchange text with phones in Bluetooth range. A route can carry
messages between Bitchat's public `#mesh` and, for example, a Matrix room.

## Status: work in progress

LitChat provides the headless backend today. It is a temporary fork of
[Witchat](https://github.com/BarefootJoey/witchat) maintained to expose the
headless interface MEDRE needs while native Witchat support is developed;
see [Exploring a Headless Interface for Witchat](https://github.com/BarefootJoey/witchat/discussions/10).
The adapter is intended to move to native Witchat support once that interface
is available. The adapter's verified Bluetooth tests used a Witchat development
build. Qualify the LitChat release on your controller and confirm receipt on
a phone before relying on unattended operation.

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

Download LitChat 0.2.0 from its
[release page](https://github.com/jeremiah-k/witchat/releases/tag/litchat-v0.2.0)
and verify the archive against `SHA256SUMS.txt`. The
[LitChat docs](https://github.com/jeremiah-k/witchat/blob/litchat-v0.2.0/README.md)
describe the package, and the
[Linux notes](https://github.com/jeremiah-k/witchat/blob/litchat-v0.2.0/docs/LINUX.md)
cover BlueZ and Bluetooth permissions.

Prepare the other connection using its [transport setup guide](https://github.com/jeremiah-k/medre/blob/main/docs/ops/transport-setup/README.md).
Add this connection under its existing `adapters` section in your private
configuration. Use the absolute path to the LitChat binary.

```yaml
adapters:
  bitchat:
    nearby:
      connection_type: subprocess
      backend_command: [/opt/litchat/litchat, --headless-mesh]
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
the route only conversations you intend to share. Public text works with the
released adapter. Public files require an adapter build with negotiated file
support and a backend started with the opt-in file flag. See the
[backend guide](docs/BACKEND.md#public-files) for both prerequisites.

MEDRE forwards live observations and uses the backend's native message
key to identify repeats across restarts. The adapter filters its own echo
and skips messages replayed from mesh history. Public text whose
authorship check failed on the backend is not bridged; text the backend
could not check (no verified peer key for the sender) is bridged and
carries the backend's unknown verification evidence. A completed local Bluetooth
handoff means the frames crossed the local writer. Check the receiving app
to confirm delivery.

## Backend

Get the [LitChat](https://github.com/jeremiah-k/witchat/releases/tag/litchat-v0.2.0)
0.2.0 release binary and place it at the path in `backend_command`. The
[backend guide](docs/BACKEND.md) covers checksum verification and describes
the protocol and stock Bitchat phone tests.

## Testing without hardware

The default suite tests configuration, MEDRE routes, and the subprocess
protocol with a deterministic fake backend. The opt-in `bitchat_real` tier
exercises a separately installed LitChat binary and an idle Bluetooth
controller.

## Development

```bash
.trunk/trunk check --fix --all
.trunk/trunk check --all --no-fix --ci
```

Adapter tests run against a MEDRE source checkout and its locked uv
development environment; see [CONTRIBUTING.md](CONTRIBUTING.md).
