# Live radar — legacy web prototype

The old Next.js prototype used PumpPortal WebSocket `wss://pumpportal.fun/api/data?api-key=...` and `subscribeNewToken`. PumpPortal is a third-party provider, not an official Pump.fun API. This web prototype is retained temporarily for migration history only; it is not the native Android product and is not the production event service.

Its 0–100 value is data completeness only, not a buy signal, safety score or probability of profit. No persistence, robust replay, validated latency, on-chain safety checks, wallet signing or trading execution existed in that prototype.
