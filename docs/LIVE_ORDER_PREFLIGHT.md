# LIVE exact-notional order preflight

This is a read-only safety stage for the future LIVE execution path. It requests a Jupiter Swap API v2 order for an exact input amount and the dedicated Turnkey wallet address, then simulates the unsigned assembled transaction on two independent Solana RPC providers.

## Invocation

Run from the repository root in an environment with collector dependencies installed:

```bash
PUMPPILOT_ORDER_MINT="<token mint>" \
PUMPPILOT_ORDER_AMOUNT_LAMPORTS="10000000" \
TURNKEY_SOLANA_PUBLIC_KEY="<dedicated wallet public key>" \
SOLANA_PROVIDER_A_HTTP="<provider A HTTPS RPC>" \
SOLANA_PROVIDER_B_HTTP="<provider B HTTPS RPC>" \
python -m collector.live_order_preflight
```

Optional: `JUPITER_API_KEY`, `SOLANA_PROVIDER_A_BEARER_TOKEN`, and `SOLANA_PROVIDER_B_BEARER_TOKEN`.

The input amount is denominated in lamports because the input mint is wrapped SOL. The mint and wallet address are public identifiers; RPC/API credentials must be provided as environment secrets and never pasted into source or logs.

## Checks

- Exact input amount, assembled unsigned transaction, request ID, route labels, price impact and platform fee.
- Transaction size ceiling and supported transaction version.
- Explicit network-fee fields; absent fee components remain missing.
- Two distinct HTTPS RPC endpoints, successful `simulateTransaction` results and context slots within two slots.
- Explicit fail-closed output for missing Token-2022 transfer-fee verification, program/account allowlist, Turnkey signing, finalized reconciliation and durable arming/kill-switch.

## Safety boundary

This module never signs, broadcasts, calls Jupiter `/execute`, records a fill or changes wallet balances. The unsigned transaction is held in memory only and is not included in the output. A successful simulation does not make an order executable: `execution_ready` remains false until every missing control is implemented and independently validated.

The module is an on-demand preflight primitive, not an always-on service.