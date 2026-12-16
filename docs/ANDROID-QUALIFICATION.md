# LitChat Android qualification

This is an owner-approved physical qualification, not part of the default test
lane. The Linux LitChat backend and an Android **stock Bitchat reference
client** are distinct endpoints; do not assume LitChat is the phone app.
Use the actual backend release/commit and APK package/version in the evidence.
The earlier Witchat text run does not qualify LitChat files.

## Prepare the host

1. Use the owner-selected Linux lab host with BLE, a working LitChat binary,
   the pinned MEDRE stack, and the Android SDK platform tools. Do not install,
   replace, pair or flash a device without approval. Use an isolated synthetic
   public test audience (public mesh content is not confidential).
2. Enable developer options/USB debugging on the phone with its owner and
   authorize the host. Run `adb devices -l` locally and select one device.
   Do not attach the raw listing, serial, device paths or personal logs to a PR.
   Determine the actual installed reference client's package locally; do not
   guess from the app name or overwrite the owner's existing install.
3. Run `python tools/android_preflight.py --serial "$PHONE" --package "$APP"`.
   This selects the exact device and reads only state, Android SDK, package
   version and per-user install state (no app launch, install, file push,
   setting change or logcat). The package must be installed for at least one
   user; a settings record retained after an uninstall does not pass.
   Keep its small JSON result, not the serial. The ADB daemon may start locally.
4. Verify LitChat 0.2.0 binary provenance (exact commit and SHA-256, not just a
   filename), adapter and core commit, BLE controller availability, and
   `--headless-mesh --headless-public-files` negotiation. Set
   `attachments.enabled` in MEDRE and explicit public test routes. Start with
   a separate lab state directory. Never erase existing app or bridge state.

## Test in stages

| Stage        | Required observation                                                                                                                                                                                                                  |
| ------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Local        | Hello fixes peer identity and file ceiling; ready/degraded transitions; zero competing backend owners                                                                                                                                 |
| Text         | Phone→LitChat→MEDRE and reverse; short and fragmented UTF-8 text (including 728-character regression); independent exact recipient observation                                                                                        |
| Public files | Known synthetic small PNG/text files in both directions; compare byte count and SHA-256 on the receiving side, verify safe filename, signed authorship, negotiated ceiling and exactly one admission                                  |
| Route        | Phone→LitChat→MEDRE→Matrix and reverse; use an explicitly provisioned test room; repeat with encryption and independent recipient decryption/media download                                                                           |
| Boundaries   | Reject unsigned/unverified files, over-limit files, unsupported captions and invalid destinations; test link loss, no-link/refused/partial/uncertain results, queued/deferred feedback, cancellation and restart without blind replay |
| Android      | Foreground first, then owner-approved background/idle/resume with separate observations; record Android version and client version, do not infer background support from foreground success                                           |
| Teardown     | Stop the bridge, verify backend exit and radio release; Linux parent-death separately from macOS/Windows ownership guarantees                                                                                                         |

The ADB preflight deliberately does not inject UI actions. Where automation
is useful, the owner selects the app/test screen and approves individual
interactions. Use synthetic data, avoid screenshots containing private
messages, and keep raw artifacts local. A backend `sent_local` result or
Matrix send response is not proof of independent recipient receipt. Report
failed, skipped and unavailable stages explicitly; no native capability or
release promotion until the applicable tests pass.

See [backend contract and setup](BACKEND.md) for the canonical flags, ownership
and delivery semantics. This guide does not change that wire contract.
