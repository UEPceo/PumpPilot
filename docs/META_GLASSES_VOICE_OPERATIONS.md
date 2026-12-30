# PumpPilot Glasses — voice operations and monitor alerts

Status: implementation in progress on feat/meta-glasses-voice-ops-alerts. This document distinguishes implemented code from the monitor/DAT/hardware acceptance work still open.

## Scope

This work adds three Android/VPS capabilities and routes existing PumpPilot monitor alerts to the Ray-Ban Meta Gen 3 through the paired Android phone:

- B — typed voice command controller.
- C — authenticated realtime event gateway.
- D — deterministic voice response renderer.
- Existing monitor alert delivery to the glasses, with deduplication, severity routing, acknowledgement and replay after reconnect.

The VPS remains authoritative. Android is the Meta device bridge and authenticated client, never the trading host. The glasses cannot sign, submit, broadcast, withdraw, enable LIVE or alter risk limits.

## Existing integration to reuse

The current Android client already has device pairing, rotating refresh tokens encrypted with Android Keystore, authenticated HTTPS, WSS graph streaming, `GET /v1/strategy/telemetry`, `POST /v1/paper/control` (pause/resume only), and `POST /v1/assistant/chat`. Device scopes include `assistant:chat`, `strategy:read` and `strategy:control`.

Do not create a second device-authentication system. Reuse device sessions and require explicit scopes for new endpoints. Existing tokens do not acquire new scopes automatically.

Meta Wearables Device Access Toolkit (DAT) is integrated as an Android adapter dependency. Before enabling it for everyday use, validate the exact Gen 3 SKU and DAT capabilities against a physical device. Background capture is kept alive only by the explicit Android connected-device foreground service; no undocumented Hey Meta invocation or OS survival guarantee is assumed.

## B — Voice command controller

Add a platform-neutral command model and Android voice controller. Speech recognition must produce a typed intent, not an arbitrary URL, SQL fragment, shell command or direct API call.

Initial allowlist:

| Intent | Required scope | Effect |
|---|---|---|
| GET_STATUS | strategy:read | Read runtime and health |
| GET_BALANCE | wallet:read | Read wallet/account balance |
| GET_POSITIONS | strategy:read | Read open positions |
| GET_PNL | strategy:read | Read reconciled realized PnL |
| GET_LAST_TRADE | strategy:read | Read last closed/reconciled trade |
| GET_ALERTS | strategy:read | Read active/recent monitor alerts |
| GET_MARKET | market:read | Read market observations with freshness labels |
| ASK_ASSISTANT | assistant:chat | Ask existing assistant endpoint |
| PAUSE_PAPER | strategy:control | Pause explicitly selected PAPER account |
| RESUME_PAPER | strategy:control | Request existing guarded resume path |

Do not add a generic command or free-form tool execution intent. The parser must reject ambiguous account, amount, token or action references. Read-only intents may execute after confidence and entity validation. Pause/resume require spoken read-back and explicit confirmation; resume must still pass all server-side quorum, integrity and risk gates. A voice confirmation cannot override a server refusal.

For each command record: device/session ID, intent, normalized arguments, parser confidence, confirmation state, request ID, server result, timestamps and failure code. Do not persist raw audio by default. Redact secrets and wallet-private material.

## C — Realtime event gateway

### Implemented on the feature branch (not yet CI-verified)
- PostgreSQL migration `174_meta_glasses_device_events.sql` creates the durable event outbox, session-scoped acknowledgements and a serialized cursor allocator. The allocator locks a singleton row before checking idempotency and incrementing the cursor; it does not depend on sequence allocation order.
- `collector/device_events.py` validates monitor transition envelopes, rejects credential-like fields, bounds payload/text sizes and persists idempotently inside a caller-owned transaction.
- `collector/api.py` exposes bounded HTTP replay, authenticated WSS replay with periodic session/revocation re-check, and per-device acknowledgement. Replay cursors older than retained events fail with an explicit resync response.
- `events:read` is a new explicit scope. Existing device sessions/tokens are not widened; the pairing-code issuer must deliberately grant it.
- The host monitor can publish through `POST /internal/v1/monitor/events` using the dedicated `PUMPPILOT_MONITOR_EVENT_SECRET` HMAC key and timestamp/nonce/signature headers. Nonces are single-use and expire from replay storage; the secret is separate from PAPER/Devnet/LIVE secrets. The key is optional and the endpoint remains disabled until configured.
- Android has an authenticated replay/WSS client with exponential reconnect and jitter, persistent bounded deduplication, a strict Spanish read-only phrase parser, typed dispatch to telemetry/positions/last-trade/market/alerts and explicitly prefixed assistant-question endpoints, deterministic response rendering, alert presenter and Android TTS. The final-transcript adapter rejects partial/low-confidence/duplicate speech and uses a bounded worker queue. Meta DAT Speech 1.2.0 is connected through a user-started connected-device foreground service; the service owns both the DAT session and WSS receiver beyond Activity disposal.

Remaining: physical hardware validation; force-stop/process-death recovery (deliberately requires a user restart); notification permission UX and quiet-hours preferences; full Android lifecycle/audio tests; CI; and PAPER pause/resume voice confirmation (not exposed). The repo had no persistent transition producer behind the documented monitor categories, so the existing five-minute host supervisor timer has now been extended into the canonical producer with explicit thresholds, persistent state and signed API publication. This is a new supervisor source, not a claim that an external monitor process was discovered. Meta marks Speech experimental. The feature branch aligns with the official sample (mwdat 1.2.0, Gradle 9.7.1, AGP 9.3.3, Kotlin 2.4.21, compileSdk 37, minSdk 31, targetSdk 36); this compatibility change must pass CI before merge.


Add a dedicated authenticated WSS channel for operational events. Keep the existing graph stream contract separate.

Proposed endpoint: `GET /v1/device/events/ws?after_id=<opaque-cursor>`.

Requirements:
- Authenticate the existing short-lived access token and re-check revocation/expiry while connected.
- Require a dedicated `events:read` scope; do not silently widen existing tokens.
- Persist events in a durable outbox before publishing. Use monotonic commit-ordered IDs or opaque replay cursors; do not rely on PostgreSQL sequence allocation alone where commits can overtake.
- At-least-once delivery with client deduplication by immutable event ID. Exactly-once network delivery is not claimed.
- Bounded queues, backpressure, heartbeat, ping/pong, reconnect with exponential backoff and jitter, cursor replay and retention-expired resync response.
- Do not let a slow glasses client block collector ingestion, the Rust runtime, or alert production.
- Event payloads are versioned, size-limited, schema-validated and contain no credentials or private keys.

Event envelope:
```json
{
  "schema_version": 1,
  "event_id": "opaque-monotonic-id",
  "event_type": "monitor.alert",
  "severity": "warning",
  "occurred_at": "2026-12-30T00:00:00Z",
  "source": "monitor",
  "title": "Collector feed stale",
  "summary": "Provider heartbeat exceeded the configured freshness limit.",
  "entity": {"kind": "provider", "id": "provider-id"},
  "dedupe_key": "monitor:feed-stale:provider-id",
  "requires_ack": true,
  "expires_at": "2026-12-30T00:10:00Z"
}
```

The envelope is an illustrative schema, not a claim that the endpoint exists.

## Host supervisor event producer

Repository inspection found no persistent monitor-transition producer behind the documented exception-monitor standard. The existing operational source was the five-minute systemd PAPER supervisor timer, which generated a read-only diagnostic report but did not persist alert state or publish events. This branch extends that existing host supervisor as the canonical event producer; it does not claim to have connected an unverified external/Muse monitor process.

Implemented on this branch:
- `scripts/paper-supervisor-report.sh` captures the diagnostic exit code and invokes `scripts/paper-supervisor-monitor-events.py` from the existing timer.
- The host producer uses only Python stdlib, reads the dedicated monitor HMAC secret from the VPS `deployment/.env`, and posts to the API's loopback listener. No secret is passed in command-line arguments or written to the report.
- `collector/monitor_snapshot.py` provides a bounded read-only DB snapshot from the running collector container. It checks only the configured primary A/B provider pair and recent raw-notification reception.
- A root-only supervisor state file at `/var/lib/pumppilot-supervisor/monitor-state.json` persists active alert identities, disk samples, zero-funnel timing and a pending event queue. Writes are atomic and mode 0600. Pending transitions survive API outages and are retried with the same idempotency key.
- Open/escalated/recovered events preserve one `alert_id`; a recovery references the same alert. Unknown observations do not resolve existing alerts. Android does not evaluate these conditions.

Initial host-monitor policy (explicitly documented because the repo contained categories but no numeric producer thresholds):
- Root-volume projection: only after at least six hours of samples; warning at 7 days to exhaustion, critical at 1 day.
- Provider stale: disconnected or heartbeat older than 90 seconds, matching the existing collector healthcheck threshold. The five-minute supervisor cadence bounds detection latency; it is not a 90-second alerting SLA.
- Zero raw-reception funnel: warning after 10 minutes with no received notifications, critical after 30 minutes.
- Docker container state `Dead`: critical.
- Diagnostic/DB/Compose monitor-cycle exception: warning. An unavailable observation is UNKNOWN and does not clear an alert from that subsystem.

The producer runs every five minutes with the existing timer. It is not deployed to the VPS by this PR. Publishing remains disabled until `PUMPPILOT_MONITOR_EVENT_SECRET` is set independently (at least 32 characters) in the VPS `deployment/.env`; the API already accepts that dedicated secret. The host script will not emit events when the secret is absent.

Only emit state transitions (opened, escalated, recovered); no polling-sample spam. The event outbox remains durable and client replay handles disconnected phones. No thresholds are duplicated in Android.

Glasses routing policy:
- Critical: immediate spoken announcement; repeat only on escalation or bounded reminder if unacknowledged.
- Warning: announce once; batch/coalesce during quiet mode.
- Info/recovery: include in a spoken digest unless explicitly requested.
- User acknowledgement is receipt only; it does not resolve the monitor alert or clear a server-side safety latch.
- A disconnected phone must not cause alert loss; replay pending unexpired events on reconnect.
- Stale events must be labelled stale or omitted, never presented as current.

Provide read endpoints for active alerts and alert history, and an authenticated acknowledgement endpoint. Acknowledgement is per device/user and must not mutate the monitor's underlying alert state.

## D — Voice response engine

Build a deterministic renderer over typed API responses. The model may help phrase open-ended assistant answers, but must not fabricate operational facts or transform untrusted transcript text into actions.

Response contract:
- Every operational answer carries `as_of`, source, freshness and confidence/availability status.
- Distinguish realized PnL from unrealized estimates; never call mark-to-market or cost-basis figures realized profit.
- Distinguish PAPER simulation from landed on-chain execution.
- Distinguish provider heartbeat from complete feed coverage and provider agreement.
- Say “unknown / stale / unconfirmed” rather than filling missing values.
- Keep routine responses short; allow “explain more” follow-up.
- Critical alerts interrupt only according to user preference and OS/DAT capabilities; never claim an audio channel is available when it is not.
- Voice output must not read secrets, full wallet identifiers or sensitive logs aloud by default.

Use a response priority queue: critical alert > explicit user query > warning digest > informational digest. Apply interruption policy, quiet hours, rate limits and cancellation so old responses do not play after newer state supersedes them.

## Security and safety

- Glasses are a presentation/input surface, not an execution authority.
- No LIVE activation, order placement, transaction signing/broadcast, withdrawal, key management or risk-limit mutation.
- No voice-only authentication for sensitive actions.
- All actions revalidate permissions and current server state.
- Pair/revoke uses existing device session lifecycle.
- WSS TLS only; no public plain HTTP.
- No raw audio retention by default; camera capture is explicit and short-lived.
- Do not send private keys, seed phrases, access/refresh tokens, provider credentials or unrestricted logs to Meta services or the assistant.
- Fail closed on stale state, expired command, ambiguous intent, replay, missing scope or disconnected backend.

## Validation / acceptance gates

1. Unit tests for intent parsing, ambiguity rejection, typed dispatch, confirmation and scope enforcement.
2. API tests for event auth, revocation during idle WSS, cursor replay, retention expiry, dedupe, acknowledgement isolation and payload validation.
3. Monitor adapter tests proving every existing alert category is forwarded once per transition and recovery links to the originating alert.
4. Backpressure and reconnect tests; a slow/disconnected client must not affect ingestion/runtime health.
5. Android tests for DAT adapter lifecycle, Bluetooth/Wi-Fi loss, audio focus, interruption, cancellation, quiet hours and notification permission denial.
6. Hardware acceptance on the exact Ray-Ban Meta Gen 3 SKU: pairing, mic, audio output, user-initiated camera, background/foreground transitions and sustained session.
7. Measure end-to-end p50/p95/p99 separately: speech completion, intent dispatch, API response, event-to-audio start. Do not claim SLO attainment without measured hardware results.
8. Verify no endpoint or command can enable LIVE or submit/sign/broadcast transactions.
9. CI must pass before merge. This PR must remain unmerged until review and hardware compatibility evidence are available.

## Delivery sequence

- B1: typed read-only parser/dispatcher and deterministic API rendering (partial implementation present; command audit and DAT speech input remain open).
- C1: durable event outbox and authenticated HTTP/WSS replay gateway (code and integration tests added; CI validation pending).
- M1: adapter from the existing monitor alert source to the outbox, transition dedupe and recovery correlation.
- D1: deterministic response renderer and Android TTS primitive (implemented); priority/quiet-hours/interruption policy and alert delivery integration remain open.
- B2: guarded PAPER pause/resume voice confirmation.
- Hardware DAT adapter and end-to-end acceptance only after exact SKU compatibility is confirmed.

This sequencing avoids shipping a voice surface that can issue commands before its authentication, replay and alert semantics are proven.


## DAT compatibility and rollout constraints

Meta's Wearables Device Access Toolkit team confirmed that Ray-Ban Meta Gen 3 is supported by DAT 1.0. The SDK's Android DeviceType is not a reliable generation discriminator; capability detection must be based on the capabilities actually available, not a Gen 2-only enum check. See the Meta maintainer confirmation in the [Gen 3 support discussion](https://github.com/meta/meta-wearables-dat-android/discussions/185) and the [DAT 1.2.0 changelog](https://github.com/meta/meta-wearables-dat-android/blob/main/CHANGELOG.md).

The on-glasses Speech capability is still labelled experimental by Meta. It requires the app to be enabled in Wearables Developer Center and the user to grant DAT Permission.MICROPHONE through Meta AI; the Android app then attaches Speech to a STARTED DeviceSession and collects final/partial transcriptions. Meta currently limits this capability to development/beta use rather than public production release channels. The current PumpPilot Android build uses an older Android toolchain and minSdk 26; the official DAT 1.2.0 sample uses compileSdk 37 and minSdk 31. Do not add the SDK dependency or raise the app's minimum Android version without treating that as a deliberate build compatibility change and getting CI green.


## DAT Android configuration

- SDK artifacts: `com.meta.wearable:mwdat-core:1.2.0` and `com.meta.wearable:mwdat-speech:1.2.0`.
- Gradle manifest properties: `mwdat_application_id` and `mwdat_client_token`. Both default to `0` for Developer Mode; production attestation requires the real Wearables Developer Center values.
- Configure the app's Meta AI callback scheme as `pumppilot`; the manifest routes `pumppilot://` back to the singleTask MainActivity.
- DAT Speech is experimental and may only be used for development/beta testing, not public production release channels.
- DAT Speech and the authenticated WSS receiver now run inside `MetaGlassesService`, a user-started Android foreground service declared as `connectedDevice`. It survives Activity disposal and ordinary removal of the app task while Android keeps the service alive. It is `START_NOT_STICKY`: force-stop or process death ends microphone capture and requires an explicit user restart; no silent microphone auto-restart is attempted.
- Android TTS requests transient may-duck audio focus. If spoken alert delivery is unavailable, the service attempts a normal Android notification; if neither delivery path accepts the event, it is not acknowledged and WSS replay can retry it.
- Quiet-hours preferences, user-configurable alert priority and sustained hardware/background validation remain open.


## Muse repair request — voice consent gate

Implemented on this feature branch:
- After `GET_STATUS`, Android evaluates the typed response. A missing/non-live PAPER heartbeat, stale/degraded/unavailable strategy health or a runtime-reported error arms a one-shot spoken prompt: **“¿Pedir a Muse reparación?”**. A normal `entries_frozen` gate by itself is not treated as a fault.
- A newly opened or escalated `critical` monitor event is announced first; only after successful audio presentation does Android ask the same question. Recovered and non-critical events do not trigger this repair prompt.
- The next final transcription is treated as confirmation only while the 30-second consent window is pending. Spanish yes/no vocabulary is closed and requires confidence >=0.88. “Sí” submits once; “No” cancels; ambiguous speech does not submit; expiry fails closed. A new request UUID provides end-to-end idempotency.
- The Android request is sent only after explicit “Sí” to authenticated `POST /v1/device/muse/repair-requests`. The API validates and persists a bounded diagnostic-only report in `collector_muse_repair_requests`; retries with the same request ID are idempotent and conflicting payloads are rejected. The endpoint requires the paired device's existing `events:read` scope.
- Reports contain event identity, severity, timestamp, title and bounded diagnostic summary. No audio, tokens, private keys or arbitrary shell/URL instructions are included. The API only queues a request; it does not run repairs, deploy code, change risk controls or execute trading operations.

**External dispatch is not yet complete:** the queue currently returns `dispatch_status=awaiting_muse_dispatch`. Repository and available account integrations do not identify a configured WhatsApp provider, Muse WhatsApp recipient, or outbound webhook. Do not report the request as delivered to Muse/WhatsApp until a Muse-side consumer and the WhatsApp delivery channel are configured and receipt is confirmed. Required remaining integration: Muse consumer claims queued requests over the private authenticated channel, sends the diagnostic report to the agreed WhatsApp destination, and acknowledges dispatch with a delivery receipt/status. No WhatsApp credentials or destination are hardcoded in the app.


## WhatsApp handoff to Muse

After the user confirms a repair request by voice, the VPS durably queues the bounded diagnostic report. Android then posts a notification with an explicit **Compartir informe** action. The action opens the Android Sharesheet with the report as plain text; the user selects WhatsApp and the saved Muse contact, reviews the content and confirms sending inside WhatsApp. The spoken response and notification explicitly state that queueing is not delivery. No WhatsApp credentials, phone number or third-party messaging provider are stored by PumpPilot.

This is a user-mediated WhatsApp handoff, not a programmatic Meta AI invocation. Meta does not currently expose a documented public API for PumpPilot to command Meta AI to send a WhatsApp message or to consume the full WhatsApp conversation. Inbound Muse replies are therefore not yet automatically ingested or spoken by the glasses; that requires a supported inbound integration or an explicit user-mediated return path. Do not mark a request as delivered or a repair as completed based solely on queue acceptance or opening the Sharesheet.


### User-mediated WhatsApp reply return path

- Muse's WhatsApp message is not read or scraped by PumpPilot. The user explicitly shares the WhatsApp message to the PumpPilot Android share target.
- PumpPilot previews the shared text and asks for a second, in-app confirmation before forwarding it to the paired-device API.
- The API persists a bounded (2,000-character) reply as a durable event scoped to the originating device session. Other paired sessions cannot read it.
- The authenticated WSS event gateway replays the event at least once; Android deduplicates by event ID, speaks the reply through the glasses, and ACKs only after audio or notification handoff succeeds.
- This completes a consented, user-mediated round trip. It is not automatic WhatsApp inbox access, and does not claim that Meta AI exposes a programmatic send/receive API.


Operator flow: keep the paired Meta glasses service running on Android; in WhatsApp, use the message's Share action on Muse's reply and choose PumpPilot. Check the sender and text in PumpPilot, then tap **ENVIAR A LAS GAFAS**. The API acknowledgement means the reply is queued for the paired glasses, not that the audio has already played. If the glasses are disconnected, the durable event is replayed after reconnection.
