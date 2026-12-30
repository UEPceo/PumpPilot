# Android collector API integration

## Build and runtime configuration
The API base URL can be supplied as a Gradle property for a controlled release build:

```bash
./gradlew :app:assembleDebug -PPUMPPILOT_API_URL=https://collector.example.com
```

It can also be configured on the device in Inicio > Conexión con VPS. The app accepts HTTPS only, rejects embedded credentials/query strings/fragments and the placeholder `.invalid` host, persists the public endpoint, and provides a `/health` check before pairing. Changing backend is disabled while a device session or feed is active; revoke the current session first. Refresh tokens are encrypted separately per endpoint so a token for one server is never sent to another.

The default build URL remains deliberately `https://api-not-configured.invalid`. CI APKs therefore remain unpaired/unconfigured until a real HTTPS endpoint is entered. No API key, JWT signing key or provider credential is compiled into the APK. A successful CI APK build does not prove a deployed backend connection.

**Upgrade note:** refresh tokens created by older app versions used a single global storage namespace. This version deliberately does not migrate that token because its backend origin cannot be proven. After upgrading, an existing installation may need to revoke/re-pair the device with the configured backend. This is a one-time authentication recovery; it does not affect the server-side PAPER ledger or wallet state.

## Pairing
1. Deploy the collector API behind TLS and set a random server-only `PUMPPILOT_JWT_SECRET`.
2. Issue a one-time code from the server/operator environment:
   `docker compose -f docker-compose.collector.yml run --rm collector python -m collector.pairing_admin issue --scopes graph:read,lab:read,lab:write,assistant:chat,strategy:read,strategy:control,events:read --ttl-minutes 10`
3. Enter the code in Radar > Vinculación > Vincular. The code is used once and is not stored.
4. The access token stays in process memory for 15 minutes. The rotating refresh token is encrypted using AES-GCM with a non-exportable Android Keystore key. App backup is disabled.
5. Use Revocar to invalidate the server session and clear local refresh-token storage.

## PAPER dashboard controls
The Android dashboard reads the latest `paper_runtime` heartbeat from `/v1/strategy/telemetry`. It only reports the runtime as alive when a `ready` or `healthy` heartbeat is no older than 30 seconds; account eligibility alone is never shown as a live process.

`POST /v1/paper/control` requires the dedicated `strategy:control` device scope and accepts only `pause` or `resume` for an explicit PAPER account ID. Pause writes the account pause/freeze and an `operator_pause` integrity event transactionally. Resume delegates to the existing audited unpause path: configured dual-provider quorum must be healthy, LIVE must be disabled, integrity freezes require an operator reason, and risk-limit freezes require the separate reconciled risk-review workflow. It never starts/stops a container, signs a transaction, broadcasts, or enables LIVE. If the heartbeat is absent/stale, the app reports runtime state as unconfirmed.

## Wallet graph
- Opening On-chain with a paired session auto-starts the authenticated read-only WSS feed: a cold feed bootstraps the latest 200 persisted source rows through the replay-safe cursor, then follows live events. Reconnects resume from the latest received cursor, never the initial one.
- Wallet/token/pool node colors come from explicit entity kinds (stream actor wallet -> mint; neighborhood `nodes[].kind`; token -> curve/PumpSwap pool liquidity links), not from id prefixes. At most 24 entities are drawn; the buffer holds the last 300 deduplicated events in deterministic slot order, and a replayed copy never erases dual-provider quorum evidence.
- A one-hop neighborhood query merges its richest evidence per edge and never lowers the stream cursor.
- The map does not infer beneficial ownership or realized PnL; cluster candidates stay dashed hypotheses.

## Parallel side-by-side app
The `parallel` build type (`com.uepceo.pumppilot.parallel`, "PumpPilot Parallel") installs next to the standard app without replacing it and is permanently signed from GitHub Actions secrets. See `docs/ANDROID_PARALLEL_APP.md`.

## Virtual lab relay
Sharing is disabled by default. In Laboratorio the user must tick the consent checkbox and press Iniciar compartición. Only allowlisted synthetic scenario events, sequence numbers and timestamps are sent. The user can stop the session; a WSS disconnect also closes the server session. Local scenario selection does not execute the Rust engine; authoritative engine tests remain in headless CI.

## Operational boundary
The app has not been tested against a deployed production endpoint in this change. Android CI covers compilation, unit tests and debug APK assembly. Before using a real endpoint, verify TLS, reverse-proxy WSS upgrade, PostgreSQL migrations, two independent RPC providers and one-time pairing. ChatGPT does not attach itself to the relay automatically; share the session export or retrieve the session through an explicitly authorized integration.

The API/worker migrations are serialized with a PostgreSQL advisory lock; both long-running services can start concurrently without racing schema changes.


## PumpPilot brain console

The Laboratorio tab is hidden from the normal navigation; its synthetic scenarios and consented relay remain internal-only. The expandable "PumpPilot · Cerebro" panel polls `/v1/strategy/telemetry` every five seconds while expanded and shows the latest strategy-health state, entry freeze, candidate queue counts and recent recorded decisions. It shows concise rules/actions, not private internal chain-of-thought.

The chat calls `POST /v1/assistant/chat` through the collector API. Configure these server-only variables:
- `PUMPPILOT_ASSISTANT_API_URL`: HTTPS OpenAI-compatible chat-completions endpoint.
- `PUMPPILOT_ASSISTANT_API_KEY`: provider key, never shipped to Android.
- `PUMPPILOT_ASSISTANT_MODEL`: model identifier.

Issue a new device pairing code including `assistant:chat` and `strategy:read`; existing tokens do not gain scopes automatically. If the model variables are absent, the chat returns service-unavailable and does not fabricate an answer.


## Meta glasses voice operations (feature branch)
The voice bridge is read-only at this stage. Meta DAT Speech 1.2.0 supplies on-glasses transcriptions; Spanish allowlisted phrases are parsed into a closed enum; partial, ambiguous and low-confidence speech is rejected. Strategy status, PAPER balance/positions/PnL and last trade use read-only endpoints; market queries require an explicit base58 mint; alert reads use the dedicated `events:read` scope; assistant chat requires an explicit `pregunta`/`consulta` prefix. No generic speech-to-tool execution exists.

The collector exposes durable event replay at `GET /v1/device/events`, WSS at `/v1/device/events/ws`, and per-session receipt acknowledgement at `POST /v1/device/events/{event_id}/ack`. Acknowledgement does not resolve an alert. The Android receiver persists a bounded dedupe set and replay cursor. Android TextToSpeech uses the system audio route; this does not prove that the exact Ray-Ban Meta Gen 3 SKU is connected or that Meta DAT provides microphone input. Hardware adapter and end-to-end testing remain gated on official SKU compatibility and physical-device validation.

Pair a new device token with `events:read`; existing sessions do not acquire this scope. No voice command can enable LIVE, place orders, sign/broadcast transactions, withdraw funds or change risk limits.


The DAT integration is enabled in the feature branch using mwdat-core and mwdat-speech 1.2.0. Android build compatibility was raised to compileSdk 37, minSdk 31 and targetSdk 36, with AGP 9.3.3, Kotlin 2.4.21 and Gradle 9.7.1. Developer Mode uses manifest placeholders mwdat_application_id=0 and mwdat_client_token=0; production attestation requires Wearables Developer Center credentials. Configure the Meta AI callback scheme as pumppilot.


The existing five-minute `pumppilot-paper-supervisor.timer` now invokes `scripts/paper-supervisor-monitor-events.py` after the read-only diagnostic report. The host producer persists alert state/pending transitions under `/var/lib/pumppilot-supervisor/monitor-state.json` and publishes through the signed internal API. Configure an independent `PUMPPILOT_MONITOR_EVENT_SECRET` (>=32 chars) in the VPS `deployment/.env`; until configured, monitor-event publication remains disabled.