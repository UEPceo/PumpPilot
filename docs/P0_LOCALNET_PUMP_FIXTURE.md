# Pump local-validator fixture

This fixture is isolated from Devnet and Mainnet execution. It clones the pinned
Pump, PumpSwap and Pump fee programs plus the exact public pool/curve accounts
listed in a manifest into a loopback `solana-test-validator` ledger. The source
RPC is used only by the validator to read public account/program state during
the initial clone. All setup transactions and swaps are submitted to
`127.0.0.1` only.

## Manifest

Create a JSON file with:

- `venue`: `pump` or `pumpswap`
- `accounts`: exact static account map for that venue, excluding the dynamic
  payer and payer ATAs. The required key names are enforced by
  `collector/localnet_pump_fixture.py`.
- Account addresses must come from the pinned IDL/account decoder and a
  confirmed pool/curve lookup. Do not copy arbitrary account names or assume
  that displayed liquidity is executable depth.

The Pump manifest requires: `global`, `base_mint`, `quote_mint`,
`base_token_program`, `quote_token_program`, `bonding_curve`,
`associated_base_bonding_curve`, `associated_quote_bonding_curve`,
`creator_vault`, `fee_config`, `associated_creator_vault`,
`system_program`, `event_authority`, `program`.

The PumpSwap manifest requires: `pool`, `global_config`, `base_mint`,
`quote_mint`, `pool_base_token_account`, `pool_quote_token_account`,
`base_token_program`, `quote_token_program`, `system_program`,
`fee_config`, `buyback_fee_recipient`, `event_authority`, `program`.

The runner derives the ephemeral payer's user ATAs and PumpSwap volume
accumulator at runtime. The current P0 round-trip harness deliberately supports
legacy SPL Token mints only; Token-2022 is rejected until the transfer-fee
extension is included in the local execution evidence contract.

## Launch

Install a Solana CLI release that provides `solana-test-validator`, set
`PUMP_LOCALNET_SOURCE_RPC` to a read-only HTTPS RPC endpoint, and launch:

```bash
python -m collector.localnet_pump_fixture \
  --manifest /path/to/pump-pool-manifest.json \
  --ledger /tmp/pumppilot-localnet-ledger \
  --fresh
```

Omit `--fresh` to reuse the previously cloned local ledger snapshot. The
script binds the validator to `127.0.0.1`, checks that the cloned program and
account set exists, and never signs or sends to the source RPC.

## Sequential round trip

Use `LocalValidatorExecutionBackend` with
`rpc_url="http://127.0.0.1:8899"` and a PostgreSQL journal pool, then call
`execute_local_pump_round_trip` with the static account map, a stable
round-trip ID, a StrategyInput decision digest, a quote-input budget, a target
BUY amount and minimum BUY/SELL outputs. The runner:

1. Creates canonical payer ATAs and wraps local SOL as WSOL.
2. Builds a pinned Pump `buy_v3/sell_v3` or PumpSwap `buy_v2/sell_v2`
   instruction and compiles one unsigned legacy transaction.
3. Runs the existing fail-closed signer guard.
4. Signs with a disposable in-memory local payer, simulates with signature
   verification, submits with preflight to loopback, waits for finalized
   confirmation, and reconciles exact token/quote account deltas.
5. Uses the exact net token amount received by BUY as the SELL input and
   persists separate journal keys `<roundtrip_id>:buy` and
   `<roundtrip_id>:sell`.

The source RPC is not a transaction destination. No Mainnet wallet, private
key, or Devnet approval is used.

## Scope

This provides instruction construction and a repeatable localnet setup path;
it does not by itself prove a successful Pump/PumpSwap round trip. P0 remains
open until CI or an operator run executes both legs against cloned program and
pool state, the journal evidence is imported by the Rust PAPER daemon, and
Neon shows exactly one BUY fill, one exact SELL fill, one closed outcome and
one score after injected restarts at each boundary.
