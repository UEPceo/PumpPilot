# PumpPilot Devnet Orca planner

This package is the first isolated Devnet DEX integration tranche. It uses the official Orca high-level TypeScript SDK and the explicit `WhirlpoolDeployment.devnet` deployment.

The planner requires two independently configured HTTPS Devnet RPC URLs, verifies the canonical Devnet genesis hash on both, checks that the pool and deployment config are owned by the official Whirlpool program on both providers, and compares their account data hashes before requesting a quote.

It currently plans the SOL-to-token buy leg only: input must be wrapped SOL, capped at 0.005 SOL (5,000,000 lamports), with a maximum 1% slippage bound. Output is a JSON plan containing the unsigned base64 transaction and the SDK quote.

## Run

From this directory:

```sh
npm install --no-audit --no-fund
npm test
npm run plan -- --rpc-a https://DEVNET-RPC-A --rpc-b https://DEVNET-RPC-B --wallet TURNKEY_DEVNET_PUBLIC_KEY --pool VERIFIED_DEVNET_POOL --input-mint So11111111111111111111111111111111111111112 --input-amount 1000000 --slippage-bps 50
```

Use a dedicated disposable Devnet wallet. Do not use a Mainnet URL, Mainnet wallet, or production funds.

## Deliberate limitations

This tranche is **planner-only**. It does not sign, simulate, broadcast, confirm finality, reconcile balances, or create a PAPER fill. The no-op signer exists only to let the Orca SDK derive the required instruction set. The next tranche must add a strict instruction/account allowlist before passing the unsigned transaction to the Devnet-only Turnkey signer, then dual-RPC simulation, idempotent broadcast, finality recovery, exact reverse-sell planning, and on-chain balance/fee reconciliation.

The pool address and mint are operator-supplied and must be checked against trusted pool metadata before running. The planner verifies program ownership and provider agreement, but the full pool-state/mint/vault semantic verification is not yet complete.
