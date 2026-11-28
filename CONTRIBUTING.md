# Development

## Backend pin

The adapter drives the Witchat headless public-mesh backend as a local
subprocess. The pinned, tested revision and its reproduction steps live
in [docs/BACKEND.md](docs/BACKEND.md); report that revision with every
adapter result that depends on the headless interface. The adapter
performs no network fetches for the backend — the operator supplies the
binary path through `backend_command`.

## Quality gate

Use the committed launcher for formatting and linting:

```bash
.trunk/trunk check --fix --all
.trunk/trunk check --all --no-fix --ci
```

CI runs the same all-file check. Run `.trunk/trunk upgrade` only for an
intentional toolchain refresh; review the pin changes, then rerun both
checks. Tool versions are owned by `.trunk/trunk.yaml`;
Python policy is owned by `pyproject.toml`. Renovate tracks the
inline upstream-source annotations on external pins; preserve them when
editing. Local `.zcode/`, `.core/`, reports and caches stay out of Git.

## Tests

Every default test is SDK-free: the real adapter runs against the
bundled deterministic fake backend subprocess, no Bluetooth and no
hardware. Use a MEDRE source checkout and its locked uv development
environment:

```bash
uv sync --project ../medre --locked --extra dev
uv run --project ../medre --no-sync medre dev sync --project ../medre \
    --no-sdk --sources .core/dev-sources.yaml --editable bitchat=. bitchat
uv run --project ../medre --no-sync medre dev test --project ../medre \
    --editable bitchat=. bitchat -- -q
```

The local source catalog (`.core/dev-sources.yaml`, gitignored) exists
because the core checkout's CI compatibility snapshot predates this
adapter; it is a disposable dev input, not a dependency authority.
Adjust `../medre` to the core checkout location.

The `bitchat_real` marker tier spawns the pinned real binary with a
radio-idle check first; it skips cleanly when the binary is absent or
the controller is busy and is never required for green:

```bash
uv run --project ../medre --no-sync medre dev test --project ../medre \
    --editable bitchat=. bitchat -- -m bitchat_real -v
```

Select service, soak and hardware tiers explicitly; a local default run
is not radio qualification. Every runtime change includes its
specification, schema and test updates in the same change; PR
descriptions carry behavior, compatibility, validation and release
impact.

## Adapter maintenance

Packaging and provenance, ownership and imports, offline samples and
diagnostics, tests, fake smoke sources, coordinated CI, and the adapter
contract are documented in the core
[adapter maintenance](https://github.com/jeremiah-k/medre/blob/main/docs/dev/adapter-authoring.md)
page.
