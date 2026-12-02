# On-chain signals in adaptive position supervision

The paper supervisor now receives decoded Pump/PumpSwap activity alongside the existing DEX Screener price/liquidity context.

The internal HMAC-authenticated market-context response includes:
- Unique buyers and sellers over 30 seconds and five minutes.
- Decoded event count over five minutes.
- Creator-sale status over 60 seconds, nullable when creator identity is unknown.
- Event-level provider agreement coverage. An event counts as corroborated only when two distinct providers match its signature, instruction index, program, mint, actor wallet, relation, instruction name and slot.
- A freshness flag requiring a recent decoded event and a measurable provider coverage value.

Adaptive response:
- Creator sale within 60 seconds: immediate freeze of new entries and ExitReview for the open position.
- Sellers outnumber buyers over 30 seconds: distribution regime; first observation tightens risk, persistent observation requests a 25% exposure reduction.
- Provider agreement below 100%, stale on-chain evidence, zero recent decoded events, or unknown creator identity: freeze new entries and hold the position. No automatic exit is fabricated.
- A missing or stale market feed continues to freeze entries and hold; a separate fresh size-specific sell quote is still mandatory before any executable exit could exist.

All directives continue through the existing durable position-directive API before local state mutation. The supervisor still does not submit transactions, sign, or sell. ExitReview is a review state, not an order.

The 100% provider gate is deliberately strict and may produce many no-trade periods. It is an integrity requirement, not evidence that the underlying chain history is complete. Event decoding coverage, provider fork agreement, holder concentration, token authorities, wash trading and executable pool depth remain separate audit dimensions.

The headless adaptive lab includes deterministic creator-sale, seller-dominance and provider-quorum-loss scenarios.
