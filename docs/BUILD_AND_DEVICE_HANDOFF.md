# PumpPilot — build and device handoff

Updated: 2026-12-02

## Current release boundary

PumpPilot is a research-first Android application. M1 local foundations are implemented: a user-started foreground-service container, conservative process recovery, SQLite persistence for observed events/market snapshots/paper accounts/positions/fills/decisions, reactive repository flows, and atomic/idempotent paper-fill accounting.

M2 read-only ingestion is now implemented in Android:
- Two independent HTTPS RPC and WSS endpoints are configured in-app.
- Provider URLs, including embedded API keys, are encrypted at rest with Android Keystore AES-GCM.
- The user-started foreground service subscribes to Pump.fun program logs from both WebSocket providers.
- Confirmed RPC slots are polled every 15 seconds. Provider slot spread above 32 is surfaced as untrusted; slot regression is latched as untrusted.
- Raw, timestamped Pump.fun log notifications are persisted to the existing SQLite event store with provider/signature deduplication.
- Reconnect uses bounded exponential backoff.

M2b transaction interpretation is now implemented conservatively in Android:
- The app separately subscribes to Pump and PumpSwap program logs and fetches each newly observed transaction from the same provider using confirmed `getTransaction`.
- A Kotlin decoder is pinned to the checked-in Pump public IDL snapshot and recognizes supported create/buy/sell instruction discriminators and account layouts, including Pump v2 and PumpSwap buy/sell layouts.
- Decoded instruction/account relationships are stored as separate local observations. Raw log notifications remain the primary evidence and are retained even when the RPC request fails or the decoder does not recognize a layout.
- Failed transactions, unknown discriminators, incomplete account lists and malformed data are not interpreted. Decoder output identifies an instruction relation and wallet/mint accounts only; it does not claim an executed fill, token price, balance delta or liquidity change.
- Duplicate raw notifications from the same provider/signature are prevented from triggering repeated transaction RPC requests.

M2c adds a durable two-provider quorum ledger in SQLite. Provider slots are persisted per signature, restored after process restart, and conflicting slot reports are latched rather than overwritten. The in-memory summary is bounded to 4,096 recent signatures; SQLite retains a bounded 4,096-signature quorum ledger. The feed also calls confirmed `getSignaturesForAddress` on reconnect for Pump and PumpSwap, stores returned signature/slot metadata as a distinct `pumpfun_backfill_signature` event (never as a fabricated WebSocket log), and fetches the corresponding transaction for conservative decoding. Each request is capped at 100 signatures and 1 MB of response text. A full page during recovery from an existing cursor is marked incomplete and does not advance the cursor, preventing silent loss; automatic multi-page continuation is not implemented yet. A first-run page seeds the cursor with the newest returned signature. This does not yet prove fork ancestry or commitment rollback, and a sparse Pump log stream is not treated as a slot sequence, so no false slot-gap inference is made. The Rust engine is not called through JNI, and there is no complete strategy-to-paper-ledger loop on Android. Radar/graph/assistant screens still contain legacy HTTPS/WSS backend dependencies. Turnkey is not integrated into Android; server signer/preflight code must not be copied into the APK.

Live signing, transaction broadcast, order creation and real trading must remain disabled.

## Build from GitHub Actions

The CI workflow builds a debug APK in the `android-tests` job and publishes it as the `pumppilot-debug-apk` artifact. From an Android phone:

1. Open the private repository's Actions tab.
2. Open the successful `PumpPilot CI` run for the commit you intend to install.
3. Download the `pumppilot-debug-apk` artifact.
4. Extract it and install `app-debug.apk` on the test phone. Android may ask to allow installation from the browser/file manager used for the download.
5. Keep the installation on a test device/profile. This debug APK is not a Play Store release.

If the current main commit has no successful run, do not treat an older artifact as a build of current main.

## Required validation on the target phone

- Install and launch the debug APK on the target Android device.
- Configure two independent Solana RPC/WSS providers; do not paste wallet seed phrases or private keys.
- Verify provider URLs are masked by the OS/app UI as appropriate and are encrypted at rest.
- Verify runtime Start/Pause/Stop, notification actions, process-death recovery to PAUSED, and SQLite persistence.
- Verify both WebSocket providers connect, RPC slot status updates, divergence/regression is surfaced, and raw Pump.fun events appear in the local event store.
- Test screen-off, Doze, network handover, provider outage and manual pause. Android may suspend or terminate background work.
- Record Android version, device model, test commit SHA, provider health and outcomes.

## Next implementation gates

1. M2c follow-up: multi-page `getSignaturesForAddress` continuation for gaps larger than 100 signatures, fork/commitment ancestry checks, stale-feed fail-closed state and deterministic recovery tests.
2. M3: compile the Rust engine for supported Android ABIs and expose a narrow JNI boundary; prove parity against headless fixtures.
3. M4: connect verified, timestamped market evidence to the Rust evaluator and local paper ledger; restart recovery and risk reconciliation must fail closed.
4. M5: integrate the official Turnkey Android/Kotlin user-authentication and Solana wallet flow. Never embed server API-key JSON, seed phrases, or exported private keys.
5. M6: replace legacy remote-only UI paths with local repositories, expose provider/slot/decoder/quorum/engine/database health, and test Doze, screen-off, thermal and memory pressure on the target phone.

The Android app must not claim continuous 24/7 execution. The foreground service remains explicitly user-started and must pause safely on provider disagreement, slot regression, process restart, missing evidence or stale feed. This M2 release is read-only and is not ready for automated trading.
