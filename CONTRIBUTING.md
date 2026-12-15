# Development

## Backend

The adapter currently drives the LitChat headless public-mesh backend as a
local subprocess. LitChat is a temporary fork of
[Witchat](https://github.com/BarefootJoey/witchat) while native Witchat support
is developed; see
[Exploring a Headless Interface for Witchat](https://github.com/BarefootJoey/witchat/discussions/10).
The release binary, its checksum verification, and the
qualification record live in [docs/BACKEND.md](docs/BACKEND.md); report
the backend version with every adapter result that depends on the
headless interface. The adapter performs no network fetches for the
backend — the operator supplies the binary path through `backend_command`.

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
hardware. Use an isolated environment with the released MEDRE version selected
by the adapter's dependency range:

```bash
python -m venv .venv
. .venv/bin/activate
python -m pip install -e '.[test]'
python -m pytest -q
```

To test an in-development Core checkout, install it editable into this same
environment with `python -m pip install -e ../medre`.

The `bitchat_real` marker tier spawns the real backend binary with a
radio-idle check first; it skips cleanly when the binary is absent or
the controller is busy and is never required for green:

```bash
BITCHAT_BACKEND_BIN=/absolute/path/to/litchat python -m pytest -m bitchat_real -v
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
