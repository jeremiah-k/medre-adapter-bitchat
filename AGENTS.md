# Repository guidelines

This repository is a phase-gated seed for the Bitchat adapter. Runtime code
will live under `src/medre/adapters/bitchat` once the Witchat Linux radio
and headless public-mesh interface are qualified; radio fixes and the
headless interface belong to the Witchat workspace, not here. Read
[CONTRIBUTING.md](CONTRIBUTING.md) for the phase gate and quality gate.

Use the committed executable launcher for quality checks:

```bash
.trunk/trunk check --fix --all
.trunk/trunk check --all --no-fix --ci
```

Run `.trunk/trunk upgrade` when refreshing tools, then fix and check before
committing. Python policy lives in `pyproject.toml` once it exists; tool
versions live in `.trunk/trunk.yaml`. Preserve published schema bytes and
upstream launcher bytes.

Never push to `BarefootJoey/witchat`; Witchat work goes on a local branch
pushed only to the maintainer's fork, with no upstream PRs, issues or
comments until a separate maintainer decision. Stock Bitchat phones are the
reference clients and their foreground/background results are recorded
separately. Report the tested Witchat revision with every dependent result.

Keep credentials, identities, local state, `.zcode/`, `.core/` and generated
reports outside Git. Keep each commit focused on one concern.
