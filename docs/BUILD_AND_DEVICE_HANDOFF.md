# PumpPilot — build and device handoff

Updated: 2026-12-02

## Current release boundary

The repository is a research-first Android application. The local Android M1 foundation is present: a user-started foreground-service container, conservative process recovery, SQLite persistence for observed events/market snapshots/paper accounts/positions/fills/decisions, reactive repository flows, and atomic/idempotent paper-fill accounting.

This is not yet a complete on-device trading bot. The Android runtime does not currently ingest live Solana RPC data, decode Pump/PumpSwap transactions locally, call the Rust engine through JNI, or run the full strategy-to-paper-ledger loop. The existing Radar/graph/assistant screens still contain legacy HTTPS/WSS backend dependencies. Turnkey is not integrated into Android; the Python signer/preflight code is server-oriented and must not be copied into the APK.

Live signing, transaction broadcast, and real trading must remain disabled.

## Build from GitHub Actions

The CI workflow builds a debug APK in the `android-tests` job and publishes it as the `pumppilot-debug-apk` artifact. From an Android phone:

1. Open the private repository's Actions tab.
2. Open the latest successful `PumpPilot CI` run for the current `main` commit.
3. Download the `pumppilot-debug-apk` artifact.
4. Extract it and install `app-debug.apk` on the test phone. Android may ask to allow installation from the browser/file manager used for the download.
5. Keep the installation on a test device/profile. This debug APK is not a Play Store release.

If the latest main commit has no successful run, do not treat an older artifact as a build of current main.

## Required validation before calling M1 device-ready

- CI passes Android unit tests and debug APK assembly for the exact main commit.
- Install and launch the artifact on the target Android device.
- Verify runtime Start/Pause/Stop, notification actions, process death recovery to PAUSED, and SQLite persistence.
- Verify offline behavior and confirm no automatic attempt to contact an unconfigured backend from local-runtime screens.
- Record Android version, device model, test commit SHA, and outcomes.

## Next implementation gates

1. M2: two independently configured Solana RPC providers, secure credential storage using Android Keystore, WebSocket reconnect/backoff, slot-gap detection, provider quorum, raw-first event persistence, and conservative Pump/PumpSwap decoding.
2. M3: compile the Rust engine for supported Android ABIs and expose a narrow JNI boundary; prove parity against headless fixtures.
3. M4: connect observed, timestamped market evidence to the Rust evaluator and local paper ledger; restart recovery and risk reconciliation must fail closed.
4. M5: integrate the official Turnkey Android/Kotlin user-authentication and Solana wallet flow. Never embed server API-key JSON, seed phrases, or exported private keys.
5. M6: replace legacy remote-only UI paths with local repositories, expose provider/slot/quorum/engine/database health, and test Doze, screen-off, thermal and memory pressure on the target phone.

The Android app must not claim continuous 24/7 execution: Android may suspend or terminate background work. The foreground service remains explicitly user-started and must pause safely on feed gaps, provider disagreement, process restart, or loss of required evidence.
