# MEDRE Bitchat adapter

Bring nearby Bitchat users into a chat room or radio conversation through
[MEDRE](https://github.com/jeremiah-k/medre). The adapter uses a local LitChat
process to exchange text with phones in Bluetooth range. A route can carry
messages between Bitchat's public `#mesh` and, for example, a Matrix room.
Ready-made bridge configurations for common pairings live in
[examples/README.md](examples/README.md).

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

Use a Linux host with BlueZ and a Bluetooth controller. MEDRE and this adapter
run on Python 3.11 or later. Install MEDRE as a persistent tool and add the
adapters the bridge needs through MEDRE's own package commands; the core
[package management](https://github.com/jeremiah-k/medre/blob/main/docs/ops/package-management.md)
guide covers the alternatives:

```bash
uv tool install medre
medre adapters install bitchat
```

Install the adapter for the other side of the bridge the same way (for example
`medre adapters install matrix`) and prepare that connection using its own
[transport setup guide](https://github.com/jeremiah-k/medre/blob/main/docs/ops/transport-setup/README.md).

Download LitChat 0.2.0 from its
[release page](https://github.com/jeremiah-k/witchat/releases/tag/litchat-v0.2.0)
and verify the archive against `SHA256SUMS.txt`. The
[LitChat docs](https://github.com/jeremiah-k/witchat/blob/litchat-v0.2.0/README.md)
describe the package, and the
[Linux notes](https://github.com/jeremiah-k/witchat/blob/litchat-v0.2.0/docs/LINUX.md)
cover BlueZ and Bluetooth permissions.

Draft the bitchat connection with the guided form before building routes. The
command prompts for the fields this adapter declares, validates the answers
through the adapter's real configuration model, and writes a new private YAML
file with owner-only permissions. It never contacts the Bluetooth controller,
an account, or a server, and it needs an interactive terminal:

```bash
medre config native --transport bitchat --adapter-id nearby \
  --output connections.yaml
```

The prompts, in order:

- **Backend selection**: choose `subprocess` to run the LitChat binary.
  `fake` selects the bundled deterministic test backend used by the suite.
- **Public mesh room**: the adapter serves exactly one room; Bitchat's public
  room is `#mesh`.
- **Witchat argv**: enter the backend command as a JSON array with the
  absolute path to the LitChat binary, for example
  `["/opt/litchat/litchat", "--headless-mesh"]`.
- **Relay prefix**: press Enter to keep the renderer-composed cross-transport
  attribution.

A bridge needs two enabled connections, and the route builder refuses a file
that holds only one. The guided command always writes a new file and never
edits one in place, so add the second connection by rerunning it for that
adapter's transport, passing the existing file with `--config`, and giving a
fresh `--output` path — existing entries are preserved and the merged result
lands in the new file:

```bash
medre config native --transport SECOND --adapter-id SECOND_ID \
  --config connections.yaml --output connections-2.yaml
```

If that adapter declares no native form, or you prefer hand-authored YAML,
write its connection block into the file yourself; the adapter's transport
setup guide documents its fields. The core
[guided configuration](https://github.com/jeremiah-k/medre/blob/main/docs/ops/guided-configuration.md)
page describes the full offline flow, including adapters that document a
manual setup journey instead of a form.

Use the route builder to connect `nearby` and `#mesh` to the desired room,
chat, or channel on the other adapter, then validate and run against the file
holding both connections:

```sh
medre config bridge --config connections-2.yaml --output bridge.yaml
medre config check --config bridge.yaml
medre routes plan --config bridge.yaml
medre run --config bridge.yaml
```

As a manual alternative — for scripts or reviewed templates without an
interactive terminal — write the adapter block into your private
configuration yourself. Use the absolute path to the LitChat binary;
`channel` defaults to `#mesh`:

```yaml
adapters:
  bitchat:
    nearby:
      connection_type: subprocess
      backend_command: [/opt/litchat/litchat, --headless-mesh]
```

Complete bridge templates for common pairings, including this exact block,
live in [examples/README.md](examples/README.md).

The remaining connection fields and their defaults:

| Field                           | Default      | Purpose                                                                                                                                                                                                                          |
| ------------------------------- | ------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `adapter_id`                    | instance key | Stable adapter identifier; defaults to the instance key under `adapters.bitchat`, overridable with an explicit `adapter_id` value.                                                                                               |
| `enabled`                       | `true`       | Core instance switch; `false` skips the instance without removing its configuration.                                                                                                                                             |
| `connection_type`               | `fake`       | `subprocess` runs the LitChat binary; `fake` runs the bundled deterministic test backend.                                                                                                                                        |
| `backend_command`               | none         | LitChat argv; required in `subprocess` mode with the absolute path to the release binary.                                                                                                                                        |
| `channel`                       | `#mesh`      | The single public mesh room the adapter serves.                                                                                                                                                                                  |
| `max_text_bytes`                | 32768        | Outbound text budget; the renderer truncates within it before the backend's 32 KiB bound.                                                                                                                                        |
| `startup_timeout_seconds`       | 10.0         | Wait for the backend `hello` frame and the first radio state after spawn.                                                                                                                                                        |
| `send_result_timeout_seconds`   | 10.0         | Wait for one terminal send result; expiry raises a transient error before submission, a permanent error with unknown delivery state without queue admission, and MEDRE's deferred contract only for an acknowledged queued send. |
| `shutdown_timeout_seconds`      | 5.0          | Wait for the backend `goodbye` radio release on shutdown.                                                                                                                                                                        |
| `max_pending_ingress_callbacks` | 100          | Bound on inbound publication tasks; refused messages stay retryable.                                                                                                                                                             |
| `origin_label`                  | empty        | Platform-neutral source label used by relay prefixes.                                                                                                                                                                            |
| `relay_prefix`                  | unset        | Unset keeps renderer-composed attribution; empty disables it; any other value is a custom template.                                                                                                                              |
| `identity`                      | unset        | Expected node nickname for operator display; never overrides the reported peer identity.                                                                                                                                         |
| `node_config`                   | `{}`         | Opaque per-node mapping reserved for future settings; `private_key`, `secret`, and `password` keys are rejected.                                                                                                                 |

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

## Troubleshooting

- The backend exits immediately: run the archive `.sha256` check from the
  [backend guide](docs/BACKEND.md#install-and-configure), give
  `backend_command` the absolute path to the release binary, and confirm
  the host meets the Linux archive requirements (x86-64, glibc 2.39 or
  later).
- Nothing arrives from the mesh: both peers must stay in Bluetooth range,
  the account running MEDRE needs BlueZ access to the controller, and no
  other LitChat or Witchat mode may hold the same radio; the
  [Linux notes](https://github.com/jeremiah-k/witchat/blob/litchat-v0.2.0/docs/LINUX.md)
  cover the permissions.
- A specific text never bridges: text that failed the backend's authorship
  check is dropped, and messages replayed from mesh history are skipped;
  check the sender's phone to see whether the send left the device.
- Long messages never arrive: Bitchat Android's per-sender filter hides any
  single message above 1,200 code points, relay prefix included, no matter
  how long the sender waits; the bucket refills at 20 code points per
  second only between messages, so shorten or split the rendered text and
  verify it on the phone.
- A backend process survives a crash: only Linux guarantees the backend
  dies with MEDRE; on macOS and Windows a SIGKILLed MEDRE can orphan the
  backend, so stop it manually.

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
