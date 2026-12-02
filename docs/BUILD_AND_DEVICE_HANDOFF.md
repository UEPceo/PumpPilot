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

M2c adds a durable two-provider quorum ledger in SQLite. Provider slots are persisted per signature, restored after process restart, and conflicting slot reports are latched rather than overwritten. The in-memory summary is bounded to 4,096 recent signatures; SQLite retains a bounded 4,096-signature quorum ledger. The feed calls confirmed `getSignaturesForAddress` on reconnect for Pump and PumpSwap. Each page is capped at 100 signatures and 1 MB of response text; at most three pages are fetched per batch. A durable continuation record stores the target signature and `before` cursor so later batches resume the same gap without advancing the high-water mark prematurely. Returned signature/slot metadata is stored as a distinct `pumpfun_backfill_signature` event (never as a fabricated WebSocket log), and each successful signature is fetched for conservative transaction decoding. On first run, the newest signature seeds the cursor without importing arbitrary history. This does not yet prove fork ancestry or commitment rollback, and a sparse Pump log stream is not treated as a slot sequence, so no false slot-gap inference is made. The Rust engine is not called through JNI, and there is no complete strategy-to-paper-ledger loop on Android. Radar/graph/assistant screens still contain legacy HTTPS/WSS backend dependencies. Turnkey is not integrated into Android; server signer/preflight code must not be copied into the APK.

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

1. M2c follow-up: fork/commitment ancestry checks, stale-feed fail-closed state, bounded RPC retry/backoff and deterministic multi-page recovery tests.
2. M3: compile the Rust engine for supported Android ABIs and expose a narrow JNI boundary; prove parity against headless fixtures.
3. M4: connect verified, timestamped market evidence to the Rust evaluator and local paper ledger; restart recovery and risk reconciliation must fail closed.
4. M5: integrate the official Turnkey Android/Kotlin user-authentication and Solana wallet flow. Never embed server API-key JSON, seed phrases, or exported private keys.
5. M6: replace legacy remote-only UI paths with local repositories, expose provider/slot/decoder/quorum/engine/database health, and test Doze, screen-off, thermal and memory pressure on the target phone.

The Android app must not claim continuous 24/7 execution. The foreground service remains explicitly user-started and must pause safely on provider disagreement, slot regression, process restart, missing evidence or stale feed. This M2 release is read-only and is not ready for automated trading.


## Portable learning memory (Android schema v4)

The Android local database now includes a structured `learning_memory` table and a portable snapshot path. The export includes learned-memory records, strategy decisions and evidence, observed Pump/PumpSwap events, market snapshots, provider quorum/backfill cursors, and the paper account/position/fill ledger. It deliberately excludes device runtime state (an imported backup never resumes an ACTIVE session) and device-bound RPC credentials.

The user exports a `.ppmem` file through Android's Storage Access Framework and protects it with a user-supplied passphrase. The format uses PBKDF2-HMAC-SHA256 (210,000 iterations) and AES-256-GCM with a random salt and IV; authentication failure rejects the file. Import validates format/version, row and byte limits, then merges only missing records inside one SQLite transaction. Existing local rows are not overwritten. The Android Keystore is intentionally not used for the portable file because its device key is lost on uninstall. The passphrase is never stored; losing it means the backup cannot be decrypted.

Before uninstalling, export the memory file and copy it to a separate safe location (for example, cloud drive or another device). After reinstalling, configure the two RPC providers again, then import the file. Do not store API credentials, private keys or seed phrases in the memory backup.

This backup/restore code is now implemented in source and covered by crypto unit tests; the current branch still requires a successful GitHub Actions run and a device-level export/uninstall/reinstall/import test. It is not yet a claim that the full local strategy engine or learning loop is complete.


## Android JNI bridge (initial M3)

The Rust crate is now built as both `rlib` and `cdylib`. A narrow versioned JNI ABI exposes the base `assess(TokenSnapshot)` evaluator to Kotlin. Missing numeric fields are sent as NaN and unknown authority flags as -1, preserving the evaluator's missing-critical-data rejection. The Android CI job installs NDK 27.2.12479018 and cargo-ndk, builds `arm64-v8a` and `armeabi-v7a` shared libraries, and packages them in the debug APK. The app's local runtime panel reports whether the library loads.

This is not yet a full StrategyInput bridge and is not called automatically by the feed. The Android feed does not yet source every critical field (token authorities, holder distribution, creator risk, executable exit depth/quote), so wiring it to make entry decisions would be unsafe. Fixtures/parity tests and source provenance are required before the evaluator can affect paper decisions.


## Local strategy gate

The Android Kotlin boundary now exposes `LocalStrategyEvaluator`. It refuses to call the Rust JNI evaluator unless both independent providers have observed the same signature at the same slot, the quorum record is not conflicted, and source lag is at most 2 seconds. Missing provider evidence, slot disagreement, latched conflicts and stale evidence return a blocked result before JNI is invoked. Unit tests cover each blocked path without requiring the native library.

The gate is a safety boundary, not a connected signal pipeline. The current mobile feed does not yet produce the complete verified token snapshot (mint/freeze authorities, holder concentration, creator risk, executable liquidity and sell-side quote). Until those sources are integrated and provenance-tested, the evaluator must remain disconnected from paper order generation.
