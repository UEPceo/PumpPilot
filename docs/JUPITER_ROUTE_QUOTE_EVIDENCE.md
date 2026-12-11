# Jupiter route quote and execution evidence

The quote observer uses Jupiter Swap API v2 `GET /order` without a `taker` to obtain a wallet-independent indicative quote. It records a fixed-size SOL→mint route and then requests a reverse mint→SOL quote for the exact token quantity returned by BUY. These observations are route quotes, not fills or executable guarantees.

The separate `collector/live_order_preflight.py` path requests an unsigned Jupiter order with a specified taker. It validates mint direction, exact raw input amount, minimum output, route labels, transaction size and program allowlist; resolves versioned Address Lookup Tables using two independent RPC providers; simulates the unsigned BUY transaction on both providers; and checks blockhash expiry against both providers. It does not sign, broadcast or create a fill. The SELL remains quote-only because the taker does not yet own the acquired tokens in the observed mainnet state.

The localnet ALT adapter (`collector/localnet_jupiter_alt.py`) can resolve the ALT addresses from dual-RPC evidence and require byte-identical ALT account data on the loopback validator. This is only one part of a stateful Jupiter fork: route AMM accounts, token accounts, executable program deployments, fee accounts and all required writable/read-only dependencies must also be cloned and attested. The current Pump/PumpSwap localnet fixture does not yet provide this generic Jupiter route-state clone.

The strict evidence validator (`collector/execution_readiness.py`) now requires both legs to include:
- fresh quote, blockhash and dual-RPC simulation evidence;
- exact transaction and route fingerprints;
- fee schedule account digest and provider-slot provenance;
- verified canonical ATA, owner, mint, token program and rent;
- protocol, creator, LP, Block0, network, priority, rent and Jito-tip cost components;
- exact pre/post token and quote balances, with fee components reconciled to the RPC fee total;
- Token-2022 epoch/config digest and recomputed transfer fee where applicable;
- exact BUY→SELL token-lot quantity continuity and matching intermediate account-state digest.

That validator is an acceptance gate, not a Jupiter evidence producer. Current Jupiter quotes and preflight output do not satisfy the complete round-trip contract, so `execution_ready=false` remains mandatory.

## Required completion sequence

1. Build an isolated Jupiter localnet runner using the ephemeral taker public key. Request the unsigned BUY order for that key and exact notional.
2. Resolve and attest all ALTs over independent RPCs. Clone the complete route account set, executable programs and fee/mint state into the loopback validator; reject any missing or changed account.
3. Create/fund only the local ephemeral taker and required ATAs. Replace the recent blockhash only after preserving and revalidating all transaction instructions and account identities.
4. Simulate, submit and reconcile BUY on localnet. Build the SELL against the resulting local token balance and route state, using the exact net token amount acquired by BUY; then simulate, submit and reconcile SELL.
5. Bind both legs to the same route state lineage, mint, owner and durable journal. Reconcile all fee and balance deltas before allowing the common PAPER quote contract to consume the evidence.
6. Run failure-injection/restart acceptance and then chronological OOS validation. No Jupiter quote or localnet result authorizes LIVE signing or broadcast.

The 0.1 SOL observer size is configurable and is not an executable depth guarantee. A route that cannot be cloned, simulated and reconciled at the requested size remains unavailable for execution-readiness purposes.
