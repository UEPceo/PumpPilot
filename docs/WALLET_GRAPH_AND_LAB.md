# Wallet Graph and Virtual Lab

## Wallet Graph

The graph is an evidence ledger, not a wallet-ownership oracle. Nodes represent public on-chain entities (wallet, token mint, creator, pool). Directed edges represent observed facts: created, bought, sold, funded_by, trades_in, migrated_to. `cluster_candidate` is explicitly a hypothesis and must never be rendered as proven common ownership.

Every edge observation must retain provider, signature, slot, event index, observed/received timestamps, quote amount and confidence. The Rust graph core deduplicates by (signature,event_index), preserves time bounds and amount totals, and exposes neighborhoods for tracing. It does not infer a link from mere temporal proximity. Cluster scoring must combine multiple independent signals (funding source, timing, repeated coordination, shared fee payer) and display its evidence and confidence.

### UI contract
- Top-level simplified tabs: Radar, Mapa, Laboratorio.
- Map: token/creator at the center; nearby wallets and pools; relation type and direction; time window and confidence filters.
- Wallet detail: recent buys/sells, tokens touched, first/last seen, funding path, realized performance only where complete closed-trade accounting exists.
- Color/shape may distinguish entity types; line style distinguishes observed facts from candidate links.
- A wallet score must include sample size, observation window and data coverage. Do not rank wallets from unrealized gains or partial histories.
- UI must clearly label demo/fixture data until backed by live decoded events.

## Virtual Lab

The Android Laboratory tab currently runs clearly labelled local synthetic scenarios, records counts/results in app memory and can share a JSON session report through the Android share sheet. This provides a manual route to attach a test report to a ChatGPT conversation; it is not unattended live access. Scenarios: organic launch, creator dump, liquidity removal, coordinated related-wallet selling, feed gap, and unavailable sell route. The Rust `lab::run_scenario` exercises the same rug-pull assessor and asserts expected block/pass outcomes.

### Shared telemetry protocol (backend work still required)
Transport: authenticated WSS only. Each session has a random UUID, short-lived scoped bearer token, build version, sequence counter and explicit user consent. Never send seed phrases, private keys, signing material, RPC credentials or account secrets.

The Android graph subscriber currently accepts the following WSS server event envelope (one JSON object per text frame):

```json
{
  "type": "wallet.graph.edge",
  "from": "wallet:...",
  "to": "token:...",
  "relation": "bought",
  "signature": "...",
  "event_index": 0,
  "provider_id": "geyser-primary",
  "slot": 123456,
  "observed_at_ms": 1790000000000,
  "confidence": 0.98,
  "amount_quote": 0.25
}
```

The client deduplicates by signature/event index and caps its in-memory view at 300 events. A production graph must query history from the backend; the mobile list is not the authoritative ledger.

Client messages:
- `lab.session.start`: session id, build version, mode (`synthetic` or `paper_replay`), consent flag.
- `lab.event`: monotonically increasing sequence, event type, timestamp, scenario, sanitized payload.
- `lab.snapshot`: counters, test outcomes, engine version, feed health, latency percentiles and data-coverage metrics.
- `lab.session.end`: final counters and end timestamp.

Server must acknowledge sequence numbers, deduplicate retries, cap message size/rate, reject unknown schemas, redact secrets and store sessions/events in `collector/wallet_graph_lab.sql`. Synthetic, paper-replay and live-observation sessions must remain visibly distinct. No real orders are sent from the lab.

### ChatGPT analysis boundary
A backend relay can make a user-consented test session available through an authenticated export or a connected analysis endpoint. ChatGPT cannot silently attach to a running Android process, maintain an unattended live socket, or watch the app in the background. Until a supported connector/relay is implemented and explicitly shared in a conversation, analysis is limited to session exports or data the user provides. Do not claim real-time AI observation.

## Current implementation boundary
Implemented in this branch:
- Rust evidence-backed graph model and unit tests.
- Rust deterministic virtual rug-pull scenarios using the production screening function.
- Android navigation tabs and simplified graph/lab screens.
- SQL schema and WSS telemetry contract documentation.

Not implemented yet:
- Live Solana event decoder -> graph ingestion.
- Graph API/query service, authenticated push and graph persistence migration.
- Real graph canvas layout, filtering, wallet detail drill-down and graph performance limits.
- Shared lab WSS endpoint, scoped session-token issuance, server acknowledgements, telemetry ingestion and replay.
- App persistence and live feed -> lab scenario binding.
- Instrumented Android UI tests and load/abuse tests.

No wallet signing, live order execution or automatic trading is introduced by this feature.


## Android feed authentication gate
The Android WebSocket client now requires a short-lived bearer token and rejects missing, whitespace-containing or oversized tokens before opening a socket. No long-lived API secret is embedded in the APK. The current UI deliberately passes no token because the HTTPS session-token issuer/backend is not deployed yet; therefore the graph feed remains disconnected until that server-side authentication flow exists. Do not remove this gate to make a demo connection work.
