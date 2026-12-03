# LIVE exact-notional order preflight

This is a read-only safety stage for the future LIVE execution path. It requests a Jupiter Swap API v2 order for an exact input amount and the dedicated Turnkey wallet address, then obtains a quote-only sell route for the exact expected token output and simulates the unsigned buy transaction on two independent Solana RPC providers.

## Invocation

Run from the repository root in an environment with collector dependencies installed, or use the manual [GitHub Actions workflow](../.github/workflows/live-order-preflight.yml) after it is merged:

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
- Two distinct HTTPS RPC endpoints, successful buy `simulateTransaction` results and context slots within two slots.
- Exact-output sell route quote to estimate gross round-trip route return. The sell leg is quote-only because the wallet does not yet own the bought tokens.
- Explicit fail-closed output for missing Token-2022 transfer-fee verification, mint decimals/token-program verification, program/account allowlist, complete stressed round-trip costs, a fresh sell transaction and simulation at exit, Turnkey signing, finalized reconciliation and durable arming/kill-switch.

## Safety boundary

This module never signs, broadcasts, calls Jupiter `/execute`, records a fill or changes wallet balances. The unsigned transaction is held in memory only and is not included in the output. A successful simulation does not make an order executable: `execution_ready` remains false until every missing control is implemented and independently validated.

The module is an on-demand preflight primitive, not an always-on service.