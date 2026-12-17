# Bridge configuration examples

Complete, ready-to-edit bridge configuration templates for the MEDRE Bitchat
adapter. Copy a file, replace the placeholder hosts, rooms, channels, and
identifiers with your own values, and run `medre config check` and
`medre routes plan` on the result. The templates contain no secrets: keep
credentials and account material out of YAML, and supply them through the
environment overrides or guided setup commands described in the
[README](../README.md) and each transport's setup guide. The SimpleX Chat
templates already set the longer `adapter_start_timeout_seconds` that its
native startup needs.

## Choosing a template

- Bridge two radio or off-grid transports directly: the mesh pairings below
  connect Bitchat's nearby Bluetooth mesh with Meshtastic, MeshCore, or LXMF.
- Bridge Bitchat into a privacy-focused chat network: the FOSS chat pairings
  connect the same `#mesh` room with Matrix, XMPP, Chatmail, or SimpleX Chat.
- Bridge several transports through one runtime: the multi-adapter templates
  show every pairwise route a larger deployment needs and work as reference
  material when composing your own file.

Prepare each transport first with its own guide. This adapter's
[README](../README.md) covers the LitChat backend, and the partner transports
are documented in MEDRE's
[transport setup guides](https://github.com/jeremiah-k/medre/blob/main/docs/ops/transport-setup/README.md)
and in the partner adapter repositories
([meshtastic](https://github.com/jeremiah-k/medre-adapter-meshtastic),
[meshcore](https://github.com/jeremiah-k/medre-adapter-meshcore),
[lxmf](https://github.com/jeremiah-k/medre-adapter-lxmf),
[matrix](https://github.com/jeremiah-k/medre-adapter-matrix),
[xmpp](https://github.com/jeremiah-k/medre-adapter-xmpp),
[chatmail](https://github.com/jeremiah-k/medre-adapter-chatmail),
[simplexchat](https://github.com/jeremiah-k/medre-adapter-simplexchat)).

## Mesh and off-grid pairings

| Template                                           | Adapters            | Purpose                                                                    |
| -------------------------------------------------- | ------------------- | -------------------------------------------------------------------------- |
| [meshtastic-bitchat.yaml](meshtastic-bitchat.yaml) | Meshtastic, Bitchat | Carry radio traffic between a Meshtastic node and the Bitchat public mesh. |
| [meshcore-bitchat.yaml](meshcore-bitchat.yaml)     | MeshCore, Bitchat   | Relay a MeshCore radio channel into the Bitchat public mesh.               |
| [bitchat-lxmf.yaml](bitchat-lxmf.yaml)             | Bitchat, LXMF       | Exchange short messages between the Bitchat mesh and LXMF over Reticulum.  |

## Privacy and FOSS chat pairings

| Template                                             | Adapters              | Purpose                                               |
| ---------------------------------------------------- | --------------------- | ----------------------------------------------------- |
| [matrix-bitchat.yaml](matrix-bitchat.yaml)           | Matrix, Bitchat       | Carry a Matrix room into the Bitchat public mesh.     |
| [bitchat-xmpp.yaml](bitchat-xmpp.yaml)               | Bitchat, XMPP         | Bridge an XMPP multi-user chat with the Bitchat mesh. |
| [bitchat-chatmail.yaml](bitchat-chatmail.yaml)       | Bitchat, Chatmail     | Bridge a Chatmail chat with the Bitchat mesh.         |
| [bitchat-simplexchat.yaml](bitchat-simplexchat.yaml) | Bitchat, SimpleX Chat | Bridge a SimpleX Chat group with the Bitchat mesh.    |

## Multi-adapter reference templates

| Template                                                                           | Adapters                              | Purpose                                                            |
| ---------------------------------------------------------------------------------- | ------------------------------------- | ------------------------------------------------------------------ |
| [meshtastic-meshcore-bitchat.yaml](meshtastic-meshcore-bitchat.yaml)               | Meshtastic, MeshCore, Bitchat         | Connect two radio networks and the Bitchat mesh in one runtime.    |
| [matrix-meshtastic-meshcore-bitchat.yaml](matrix-meshtastic-meshcore-bitchat.yaml) | Matrix, Meshtastic, MeshCore, Bitchat | Bridge a Matrix room with two radio networks and the Bitchat mesh. |
| [meshtastic-meshcore-bitchat-lxmf.yaml](meshtastic-meshcore-bitchat-lxmf.yaml)     | Meshtastic, MeshCore, Bitchat, LXMF   | Join two radio networks, the Bitchat mesh, and LXMF in one fabric. |

## Adapter notes

- Bitchat runs on a Linux host with BlueZ through the temporary LitChat 0.2.0
  headless backend while native support is in development; see the
  [backend guide](../docs/BACKEND.md) for the release binary and its
  verification steps. Messages forwarded into Bitchat are public to nearby mesh
  participants, so route only conversations intended for that audience.
- Matrix templates use plaintext rooms for simplicity. For an encrypted room,
  set `encryption_mode: e2ee_required` on the Matrix connection as the
  [Matrix setup guide](https://github.com/jeremiah-k/medre-adapter-matrix/blob/main/docs/setup.md)
  describes.
