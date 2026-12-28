# Trade-close Android notifications

## Product contract

PumpPilot sends one Android notification for each **fully closed** trade in
PAPER and LIVE. Partial reductions do not notify. The PNL is the position's
cumulative realized **net** PNL after applicable costs, never gross proceeds
or the last sell fill alone.

## Delivery

Use the ntfy Android application. The operator subscribes once to a long,
unguessable private topic. The VPS publishes to that topic over HTTPS using
ntfy's publish API. No Firebase project, Android SDK integration, APK rebuild,
device-token registration, or custom notification UI is required.

Configure the server with:
- `PUMPPILOT_NTFY_URL`: HTTPS ntfy server base URL (default may be
  `https://ntfy.sh`).
- `PUMPPILOT_NTFY_TOPIC`: private, high-entropy topic name; never commit it.
- Optional `PUMPPILOT_NTFY_TOKEN`: bearer token if the selected ntfy server
  requires authentication.

Treat the topic as a bearer secret: do not log it, expose it in API responses,
or place it in source control. For stronger privacy, use a self-hosted ntfy
instance; a private topic on the public ntfy service is not end-to-end
encrypted.

## Event and correctness rules

1. The authoritative ledger commits the full close and final cumulative net PNL.
2. In that same database transaction it inserts one outbox row, unique by
   (source_mode, trade_id, event_type). PAPER and LIVE are distinct modes.
3. A server dispatcher claims rows with `FOR UPDATE SKIP LOCKED`, publishes
   to ntfy, and records bounded retries with backoff. Event creation is
   idempotent; delivery is at-least-once.
4. Message title identifies PAPER or LIVE. Body identifies the token/network
   and net PNL with currency. Negative, zero and positive PNL are all valid.

Required event fields: event_id, trade_id, source_mode, network, token_mint,
realized_net_pnl, pnl_currency, pnl_is_reconciled=true and closed_at.

## Safety and rollout

- No notification for partial closes, rejected orders, quotes, simulations,
  stale balances or unconfirmed transactions.
- LIVE notifications require the existing LIVE execution reconciliation to
  confirm a full close and final reconciled PNL. This feature must not arm,
  sign, broadcast, or otherwise enable LIVE.
- Suppress the PNL alert if reconciliation or cost completeness is missing.
  Never substitute gross PNL.
- Do not silently drop exhausted events: retain dead-letter state and error
  code for diagnosis.
- Test duplicate close replay, partial-then-full close, negative/zero/positive
  PNL, ntfy timeout/retry, dispatcher restart and duplicate delivery.

## Android setup

Install **ntfy** from the Play Store or F-Droid, subscribe to the exact private
topic configured on the VPS, and allow Android notifications for ntfy.
The notification arrives independently of whether PumpPilot is running.
