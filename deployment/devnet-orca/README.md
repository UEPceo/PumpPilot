# PumpPilot Devnet Orca planner

This package is the isolated Devnet DEX planning tranche. It uses Orca's official high-level TypeScript SDK and the explicit `WhirlpoolDeployment.devnet` deployment.

The planner requires two independently configured HTTPS RPC hosts and verifies the canonical Solana Devnet genesis hash on both. It checks the pool and Orca deployment config owners, compares pool/config account data, then asks the SDK to derive the pool from the requested WSOL/output-mint pair and tick spacing on both providers. It rejects a supplied pool address that does not match that derived pair, an uninitialized pool, mismatched mints/config, zero liquidity, and disagreement in decoded pool state.

It independently checks both mint accounts are initialized classic SPL Token mints (Token-2022 is deliberately rejected for this first test tranche). It checks both pool vaults are classic SPL token accounts controlled by the pool PDA, have the expected mints, are initialized and non-empty, and agree across both RPCs. The SDK quote must include positive estimated and minimum output and exact requested input. Native SOL wrapping is explicitly set to the wallet ATA strategy to avoid additional ephemeral keypair signers. The final unsigned transaction is then simulated with signature verification disabled on both RPCs; both simulations must succeed, report compute usage, and be within 32 slots. The blockhash must also be valid on the second provider.

## Run

From this directory:

```sh
npm install --no-audit --no-fund
npm test
npm run plan -- --rpc-a https://DEVNET-RPC-A --rpc-b https://DEVNET-RPC-B --wallet TURNKEY_DEVNET_PUBLIC_KEY --pool VERIFIED_DEVNET_POOL --input-mint So11111111111111111111111111111111111111112 --output-mint BRjpCHtyQLNCo8gqRUr8jtdAj5AjPYQaoqbvcZiHok1k --input-amount 1000000 --tick-spacing 64 --slippage-bps 50
```

The documented Orca Devnet sample pair uses WSOL mint `So11111111111111111111111111111111111111112` and devUSDC mint `BRjpCHtyQLNCo8gqRUr8jtdAj5AjPYQaoqbvcZiHok1k`; pool address must be independently derived/verified by the SDK, not copied from an unrelated field. Use a dedicated disposable Devnet wallet.

## Guarded end-to-end Devnet round trip

A separate CLI now orchestrates one tiny WSOL→devUSDC→WSOL round trip. It does not derive the sell amount from the estimate: it waits for the buy to be finalized and reconciled by both RPCs, then passes the exact raw token balance delta into `planDevnetExitSwap`. It stops unless the buy response is `reconciled`, and reports completion only when the sell is also finalized and reconciled. It never writes PAPER fills or enables LIVE.

Required local environment (do not commit these values):
- `PUMPPILOT_DEVNET_WALLET`: public key of the dedicated disposable Devnet Turnkey wallet.
- `PUMPPILOT_DEVNET_RPC_URL_A` and `PUMPPILOT_DEVNET_RPC_URL_B`: independent HTTPS Solana Devnet RPC endpoints.
- `PUMPPILOT_DEVNET_API_URL`: HTTPS base URL of the deployed PumpPilot collector API.
- `PUMPPILOT_INTERNAL_PAPER_SECRET`: internal HMAC secret, at least 32 bytes; keep in a secret manager.

The server must separately have the Devnet runner, Devnet signing and Devnet broadcast gates enabled, a Devnet-only cluster, the same wallet bound to Turnkey, two independent Devnet RPCs and the PostgreSQL migration applied. Broadcast requires both this CLI's explicit confirmation and the server-side broadcast approval. All gates remain disabled by default.

After reviewing the disposable wallet, pool and API target, run:

```sh
npm run round-trip -- --confirm DEVNET_ONLY --pool VERIFIED_DEVNET_POOL --output-mint BRjpCHtyQLNCo8gqRUr8jtdAj5AjPYQaoqbvcZiHok1k --input-lamports 1000000 --slippage-bps 50
```

The default buy size is 0.001 SOL and the hard cap is 0.005 SOL. This spends Devnet SOL for network fees and can lose the test input if the token price moves or a later sell is blocked. If the buy reconciles but the sell planner or sell execution fails, the exact token amount and buy signature are printed; the tokens remain in the disposable wallet and must be handled through a separately reviewed recovery/exit plan. Never use a funded Mainnet wallet or Mainnet RPC.

## Bounded Devnet operation battery

The repository includes an isolated GitHub Actions battery that performs three sequential WSOL→devUSDC→WSOL round trips on Solana Devnet using the disposable Turnkey wallet. It derives the Orca pool independently from the WSOL/devUSDC mint pair and verifies the derived pool, mint accounts, vaults, liquidity and transaction simulation through two independent HTTPS RPCs.

Each buy is capped at 0.001 SOL (1,000,000 lamports), so the total buy-input budget is 0.003 Devnet SOL across six swaps. Before the first transaction, the battery requires matching wallet balances from both RPCs and at least 0.006 SOL, reserving 0.003 SOL for fees and account rent. It does not request another faucet airdrop. Every buy must reach dual-RPC finality and reconciliation before the exact raw token output is sold. Any failure stops the sequence; the runner never retries an uncertain broadcast.

The workflow starts a private loopback collector API, uses the existing append-only Devnet Orca journal in PostgreSQL, and requires the Turnkey account/public-key binding. Its first RPC is Tatum Devnet (`https://solana-devnet.gateway.tatum.io`) authenticated with the Actions secret `TATUM_API_KEY`; the second is the official Solana Devnet RPC. It reports every buy/sell signature, actual output, network fees and final wallet balance delta. It creates no PAPER fills and cannot access Mainnet. The battery is deliberately separate from the 10k/50k/100k virtual PAPER lab.

The API's internal HMAC transport permits plain HTTP only for loopback addresses (127.0.0.1, localhost, [::1]); remote API targets still require HTTPS. The operation workflow must be explicitly authorized and must never be enabled as a scheduled job.

## Deliberate limitations

This tranche is **planner-only**. It also exports `planDevnetExitSwap({ tokenMint, exactTokenAmount, ...rpcAndWallet })` for the reverse leg. That function accepts the exact raw integer quantity observed in the finalized buy balance delta; it rejects zero, floating-point values, and amounts outside u64. It builds and dual-simulates an exact-input token-to-WSOL exit plan. The PR also adds a Solders-based pre-signing guard, a Turnkey wrapper that invokes it before signing, signed dual-RPC simulation, explicit opt-in idempotent broadcast, dual-provider finality polling, finalized transaction reconciliation for exact raw token/SOL deltas, and a separate append-only Devnet execution journal in PostgreSQL. The server-side runner sequences these stages and records each transition; a recovery function checks the journal and both RPCs after restart and never rebroadcasts an uncertain submission. These are implementation primitives; they have not been used to submit a Devnet swap yet. Unsigned/signed simulation is not proof of finality. The no-op signer exists only to let the Orca SDK derive the required instruction set. The next tranche must inspect the compiled transaction with a strict instruction/account allowlist before Turnkey can receive it, then perform dual-RPC simulation, idempotent broadcast, finality recovery, exact raw-quantity reverse sell, and finalized balance/fee reconciliation.

Do not use a Mainnet URL, Mainnet wallet, production funds, or any secret key material. Never paste Turnkey credentials or wallet recovery phrases into the repository or chat.
