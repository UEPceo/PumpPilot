# Three-provider Solana RPC quorum

## Provider assignment

Preserve the deployed provider identities and endpoint assignments:

- A: Chainstack (`chainstack`).
- B: Solana Public (`solana-public`).
- C: Alchemy (`alchemy-solana-mainnet`).

Do not swap A/B or replace either endpoint when adding C. All three providers must use distinct vendor accounts and distinct HTTPS and WSS hostnames. Endpoint URLs and API keys belong only in the VPS environment file or GitHub Actions secrets; never commit them or paste them into support chats.

## Event corroboration

The collector keeps independent WebSocket subscriptions, raw notification rows, HTTP transaction hydration, checkpoints, heartbeat state, retry state and provider health per provider.

A transaction can enter the decoded evidence path only after at least two configured providers agree on:

1. The transaction slot matching the originating log notification.
2. The transaction execution success/failure state.
3. The decoded event fingerprint (program, instruction and decoded event fields).

The accepted evidence is persisted against the matching provider IDs. A dissenting provider's raw notification remains pending for bounded retry and diagnosis. A 1-1-1 split, a single response, a slot heartbeat or a matching slot alone never constitutes event quorum.

## Account and quote evidence

- Mint authority: at least two providers must agree on owner program, mint/freeze authorities, supply, decimals and initialized state; slot spread is bounded.
- Holder sample: at least two providers must agree on the exact top-account/owner sample and supply; the result remains a top-20 sample, not a complete holder distribution.
- Pump bonding curve: two providers must agree on the decoded curve state and slot window.
- Pump fee/mint account reads and PumpSwap pool/vault reads: exact account bytes and owner must match on at least two of three providers within the configured slot window. A multi-account snapshot must use the same selected provider pair for every account and its epoch read; evidence from different pairs is never mixed.
- Epoch reads: two providers must agree on the epoch.

A successful quorum does not imply the evidence is executable, profitable, or sufficient for a strategy entry. Existing market freshness, quote, risk, learning, reconciliation and execution gates remain independent.

## Degraded operation and recovery

- Three healthy providers: all three observations may be retained.
- Any one provider unavailable: the other two may continue observation and form a 2-of-3 quorum.
- Fewer than two matching independent providers: retain raw evidence, but do not authorize corroborated downstream evidence.
- One healthy provider only: observation may continue, but quorum-dependent evidence remains unavailable.
- Provider disagreement or stale slot context: fail closed.
- Provider recovery does not clear an existing integrity latch. The established independent reconciliation procedure remains mandatory.

The preflight reports transport readiness only. It explicitly does not certify that a real event quorum has already been observed. Actual event quorum is proven only by matching event evidence.

## Deployment

The collector now requires A, B and C to be configured. Before deployment, confirm that the VPS still has A=Chainstack and B=Solana Public, then add Alchemy only as C. Validate the HTTPS endpoint before writing it to the environment file; verify WSS subscription acknowledgements after restart; finally confirm recent raw notifications and actual 2-of-3 event matches in PostgreSQL.

Do not restart the VPS collector until the PR is merged and the environment file has been backed up. Keep PAPER paused and entries frozen. Do not enable LIVE, signing or broadcast as part of this provider change.
