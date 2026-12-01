"""bitchat adapter — Witchat headless public-mesh subprocess bridge.

This package does not expose a stable public API.
Import directly from submodules.

Concrete import paths::

  from medre.adapters.bitchat.protocol import parse_frame
  from medre.adapters.bitchat.transport import BitchatSubprocessTransport
  from medre.adapters.bitchat.codec import BitchatCodec
  from medre.adapters.bitchat.renderer import BitchatRenderer
  from medre.adapters.bitchat.adapter import BitchatAdapter

The adapter owns the Witchat headless public-mesh interface knowledge: it
spawns the backend subprocess, speaks the v1 newline-delimited JSON
contract on its stdin/stdout, and maps the documented events and send
results onto the MEDRE adapter contract. Protocol fixes and radio
behavior belong to the Witchat workspace, never here.
"""
