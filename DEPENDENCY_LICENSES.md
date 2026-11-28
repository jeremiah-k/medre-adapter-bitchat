# Runtime dependency licenses

The `LICENSE` in this repository covers original MEDRE-authored adapter code
(MIT). It does not change the license of imported SDK code.

This is the dependency pin-disclosure ledger: it tracks every runtime
dependency at the version pinned in `pyproject.toml`, plus any backend the
adapter ships or drives. The Python package does not exist yet, so there are
no Python pins to disclose; each dependency gets an entry here when
`pyproject.toml` first pins it.

- `witchat` at the revision pinned in `README.md` (v0.1.0,
  `905f17d322752554e077a5a0e774555c38417e50`): MIT license —
  [upstream repository](https://github.com/BarefootJoey/witchat). Witchat is
  the BLE radio backend; it runs from its own checkout and is not distributed
  from this repository.
- Review the full resolved environment and retain any required third-party
  notices when packaging a deployment.

See [MEDRE licensing](https://github.com/jeremiah-k/medre/blob/main/docs/dev/licensing.md).
