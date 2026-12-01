# Live radar — Phase 1

## Data provider
Prototype provider: PumpPortal WebSocket `wss://pumpportal.fun/api/data?api-key=...`, using `subscribeNewToken`. This is a third-party service, not an official Pump.fun API. Keep the provider key server-side.

## Flow
Browser clicks Start Bot → EventSource `/api/launches` → Next.js Node route opens provider WebSocket → subscribeNewToken → normalized event streamed to UI. Stop Bot closes the EventSource and upstream socket.

## Screening score (temporary)
The UI displays a 0–100 **data-completeness score**, not a profit probability or buy recommendation. Points are assigned for fields being present (mint, name, symbol, URI, market-cap field, bonding-curve reserve field, initial-buy field). It cannot verify that values are trustworthy or that a token is safe. Unknown data is not proof of safety. Labels reflect incomplete data only.

## Current limitations
- No persistence, replay, dedupe beyond in-memory mint list, or feed reconnect policy yet.
- Only latest 60 events are retained client-side.
- API-key configuration is required.
- The streaming route must be hosted on a Node runtime that supports long-lived SSE requests. Serverless time limits may interrupt it; for production reliability, move the collector to a persistent worker/service and publish events to the app.
- Provider timestamps and received timestamps are not yet used to calculate validated latency metrics.
- No trade execution, wallet signing, or transaction construction is implemented.
- Data is not sufficient for autonomous trading. Next screening stages must add independent on-chain checks (liquidity/curve, authority flags, creator history where available, holder concentration, transaction patterns and sellability simulation), explicit rejection rules, and audit/replay before any strategy research.

## Provider docs
PumpPortal real-time data docs: https://pumpportal.fun/data-api/real-time/
