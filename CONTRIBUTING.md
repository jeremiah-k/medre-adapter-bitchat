# Development

## Phase gate before adapter code

This repository stays a seed until the Witchat workspace qualifies:

- the pinned Witchat revision on Linux (`cargo test --locked --workspace`),
- the Linux BLE radio in both roles with public text (central first, then
  peripheral advertisement accepted by a reference client), and
- the opt-in headless public-mesh interface: live ingress, a send that
  completes local BLE handoff, honest no-peer/partial states, and bounded
  shutdown.

Keep radio fixes and the headless interface in Witchat (local branch
`feat/headless-public-mesh`, pushed to the maintainer's fork only; no
upstream PRs, issues or comments until a separate maintainer decision).
Record reference-phone results separately, foreground and background.

## Quality gate

Use the committed launcher for formatting and linting:

```bash
.trunk/trunk check --fix --all
.trunk/trunk check --all --no-fix --ci
```

CI runs the same all-file check. Run `.trunk/trunk upgrade` only for an
intentional toolchain refresh; review the pin changes, then rerun both
checks. Tool versions are owned by `.trunk/trunk.yaml`; Python policy will
be owned by `pyproject.toml` once the package exists. Renovate tracks the
inline upstream-source annotations on external pins; preserve them when
editing. Local `.zcode/`, `.core/`, reports and caches stay out of Git.

## When adapter code arrives

Adapter tests run against a MEDRE source checkout and its locked uv
development environment, like the other adapters in this family:

```bash
uv sync --project ../medre --locked --extra dev
uv run --project ../medre --no-sync medre dev sync --project ../medre --no-sdk bitchat --editable bitchat=.
uv run --project ../medre --no-sync medre dev test --project ../medre --editable bitchat=. bitchat -- -q
```

Adjust `../medre` to the core checkout location. Select native SDK, service,
soak and hardware tiers explicitly; a local default run is not radio
qualification. Every runtime change includes its specification, schema and
test updates in the same change; PR descriptions carry behavior,
compatibility, validation and release impact.

Report the tested Witchat revision with any adapter result that depends on
the headless interface.
