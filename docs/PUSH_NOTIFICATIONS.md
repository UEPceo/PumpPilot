# Trade-close push notifications

## Product contract

PumpPilot sends an Android push notification for each **fully closed** trade in
both PAPER and LIVE. Partial reductions do not produce a "trade closed" alert.
The displayed PNL is the position's cumulative realized net PNL, not the last
sell fill and not gross proceeds.

The notification pipeline must be downstream of the authoritative close
transaction. It must not infer closure from UI state, a strategy directive,
an order request, a quote, or an unconfirmed transaction.

## Delivery architecture

1. The execution/ledger adapter commits the complete close and its reconciled
   cumulative net PNL.
2. In that same database transaction it inserts one
   `push_notification_outbox` row, keyed uniquely by (source_mode, trade_id,
   event_type). PAPER and LIVE use the same event contract, but distinct mode
   values. An event with `pnl_is_reconciled=false` is rejected by the schema.
3. A server-side dispatcher claims outbox rows with SKIP LOCKED, sends FCM
   HTTP v1 messages, and records per-device delivery. Retries use bounded
   exponential backoff; invalid registration tokens are disabled. Delivery is
   at-least-once, while event creation is idempotent.
4. The Android app registers its FCM token against the authenticated user and
   installation ID. Tokens are revocable and must not be logged.

## Required payload

- `event_id`, `trade_id`, `source_mode` (`paper` or `live`)
- `network`, `token_mint`
- `realized_net_pnl`, `pnl_currency`, `pnl_is_reconciled=true`
- `closed_at`

Do not include secrets, wallet private keys, auth tokens, or unnecessary
on-chain identity data in push payloads. The app should fetch full trade
details through its authenticated API after the user opens the notification.

## Firebase provisioning

Create a Firebase project for PumpPilot, add an Android app with package
`com.uepceo.pumppilot`, enable Firebase Cloud Messaging, and supply the
resulting `google-services.json` to the Android build environment. Do not
commit project-specific Firebase configuration or service-account credentials.
Configure a server-side service account through the VPS secret store / mounted
credentials. The FCM dispatcher must use OAuth2/FCM HTTP v1, never the legacy
server-key API.

## Safety and rollout

- PAPER and LIVE are separate source modes and must be visible in the alert.
- LIVE notifications are emitted only after the existing LIVE execution
  reconciliation says the position is fully closed and the final PNL is
  reconciled. This feature does not arm, sign, broadcast, or otherwise enable LIVE.
- No alert is emitted for a partial close, rejected order, quote, simulation,
  stale balance, or unconfirmed chain transaction.
- If reconciliation or cost completeness is missing, suppress the PNL alert and
  preserve the event for operator diagnosis; never substitute gross PNL.
- Test duplicate close replay, partial-then-full close, negative/zero/positive
  PNL, multiple devices, token rotation, invalid tokens, dispatcher restart,
  provider timeout, and retry exhaustion before enabling delivery.

## Implementation status

Migration 156 establishes the durable device registry, idempotent close-event
outbox, and per-device delivery ledger. It is intentionally not a complete
FCM rollout by itself: dispatcher, authenticated device-registration API,
Android Firebase SDK/service, and PAPER/LIVE ledger emitters must be merged
and tested before enabling the feature or declaring notifications operational.
