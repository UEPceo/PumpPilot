# SPL mint authority evidence

The collector observes a mint when a confirmed Pump create instruction is decoded. It requests `getAccountInfo` at confirmed commitment from both independently configured Solana RPC providers. Provider-specific observations are persisted in `collector_mint_authority_observations`; the StrategyInput evidence endpoint exposes authority values only when both providers agree on owner program, mint authority, freeze authority, supply, decimals and initialized state, and their context slots are no more than 32 apart. Both observations must be no older than 120 seconds.

The parser validates the SPL Mint base layout (first 82 bytes) and accepts only the Tokenkeg or Token-2022 program owner. Token-2022 extension bytes are not interpreted; their presence is surfaced as metadata. Invalid COption tags, unsupported owners, short account data, absent accounts, RPC errors or missing quorum never produce authority values.

This component remains `partial` even with a valid authority quorum because holder distribution, beneficial-owner clustering and a complete rug/ownership assessment are not supplied by this adapter. It therefore cannot satisfy the full risk gate or authorize an entry. The current trigger is the decoded mint-creation event; historical mints require a separate backfill/reconciliation job. CI uses deterministic fixtures and does not connect to mainnet providers.

The adapter is read-only. It does not sign, create orders, execute paper fills or enable LIVE.

## Largest-account sample (not a holder census)

After the two-provider mint-authority quorum succeeds, the worker requests
`getTokenLargestAccounts` and maps the returned token accounts through
`getMultipleAccounts` on both providers. It validates each token-account
program owner, mint, initialized/frozen state, raw balance and account-owner
public key. Provider samples must agree exactly and remain within a 32-slot
spread; observations older than 120 seconds are not exposed as current.

The endpoint reports top-10 *token-account* balance as a percentage of mint
supply, mapped-owner count and owner-mapping coverage for the returned
largest-account sample. Solana's method returns at most 20 largest token
accounts; this is not a complete holder census, beneficial-owner graph or
proof of concentration across all accounts. Consequently `top10_holder_pct`
remains null and the overall risk component remains partial. No entry gate may
interpret the sample as a full ownership distribution.
