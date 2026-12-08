# Repository guidelines

Runtime code is under `src/medre/adapters/bitchat`; tests and schemas
belong to this provider. Core owns shared contracts and cross-provider
qualification. The adapter drives the LitChat headless backend as a
subprocess — radio fixes and the headless interface belong to the
LitChat workspace, never here. Read
[CONTRIBUTING.md](CONTRIBUTING.md) for the backend release, locked uv
setup, editable core checkouts, and test commands.

Use the committed executable launcher for quality checks:

```bash
.trunk/trunk check --fix --all
.trunk/trunk check --all --no-fix --ci
```

Run `.trunk/trunk upgrade` when refreshing tools, then fix and check before
committing. Python policy lives in `pyproject.toml`; tool versions live in
`.trunk/trunk.yaml`. Preserve published schema bytes and upstream launcher
bytes.

Run tests from this repository with the selected core environment. Every
default test is SDK-free: the real adapter against the bundled fake
backend subprocess. The `bitchat_real` tier (real backend binary, radio
idle check first) is supplementary, excluded by default, and never
required for green. Report the tested backend version
([docs/BACKEND.md](docs/BACKEND.md)) with every dependent result.
Runtime changes include their relevant specification/schema updates and
regression tests.

Never push to `BarefootJoey/witchat`; LitChat backend work belongs to the
`jeremiah-k/witchat` repository (`develop` branch), with no upstream PRs,
issues or comments until a separate maintainer decision. Stock Bitchat
phones are the reference clients and their foreground/background results
are recorded separately.

Keep credentials, identities, local state, `.zcode/`, `.core/` and generated
reports outside Git. Preserve genuine commit authorship and keep each commit
focused on one concern.
