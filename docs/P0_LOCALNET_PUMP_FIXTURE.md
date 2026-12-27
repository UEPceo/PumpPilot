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

The Pump v3 manifest requires: `global`, `base_mint`, `quote_mint`,
`base_token_program`, `quote_token_program`, `bonding_curve`,
`associated_base_bonding_curve`, `associated_quote_bonding_curve`,
`fee_config`, `buyback_fee_recipient`, `system_program`,
`event_authority`, `program`. The ephemeral payer, its two ATAs and the
Pump user-volume accumulator are derived at runtime.

The PumpSwap manifest requires: `pool`, `global_config`, `base_mint`,
`quote_mint`, `pool_base_token_account`, `pool_quote_token_account`,
`base_token_program`, `quote_token_program`, `system_program`,
`fee_config`, `buyback_fee_recipient`, `event_authority`, `program`.

The runner derives the ephemeral payer's user ATAs and the venue-specific
user-volume accumulator at runtime. Pump v3 SOL-paired trades debit the payer's
lamports directly; the backend reconciles that exact lamport delta after
subtracting the transaction fee and any in-transaction rent. PumpSwap uses the
user's WSOL ATA. The builder validates the official eight buyback recipients:
Pump v3 uses the wallet for SOL pairs, while PumpSwap uses that wallet's quote
ATA. Token-2022 base mints are supported on both venues under the
batch-51 localnet extension policy with measured transfer-fee evidence:
PumpSwap since batch 51, the Pump bonding curve since batch 54. On the
curve route a TransferFeeConfig that can actually charge remains
rejected (`pump_curve_manifest_token2022_transfer_fee_unvalidated`)
until its synthetic lab validation lands; the zero-fee configuration
measured across production curve mints is admissible.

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
round-trip ID, the original HMAC-authenticated StrategyInput envelope, a
quote-input budget, a target BUY amount and minimum BUY/SELL outputs. The
runner hashes and stores that exact envelope with both journal legs, so the
Rust importer can verify the digest and re-run the same strategy input rather
than substituting a later snapshot. It also accounts for newly-created ATA
rent and setup transaction network fees in the BUY evidence. The runner:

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
6. Captures the same ordered set of user, payer and route-message accounts on
   both legs, including pool/curve and vault accounts. The per-leg pre/post
   state digests bind the addresses and returned account data, not just the
   user's two token accounts.
7. Requires BUY's finalized post-state digest to equal SELL's pre-state digest,
   checks the same local validator genesis, payer and account-set fingerprint,
   and seals both ordered transitions into one SHA-256 trace. The trace and its
   session/context digests are appended idempotently to the SELL journal as
   `stateful_round_trip_reconciled`. Migration
   `075_localnet_stateful_round_trip_event.sql` expands the journal event
   constraint; it is included in the repository but has not been applied to
   the VPS.

This trace is strictly `cluster=localnet` evidence. It proves state continuity
inside that disposable local ledger only; it is not dual-RPC Mainnet evidence,
does not provide complete priority/Jito/Token-2022 costs, and must never be
passed as Mainnet `execution_ready`.

The source RPC is not a transaction destination. No Mainnet wallet, private
key, or Devnet approval is used.

## One-shot P0 acceptance runner

The optional Compose profile `localnet` builds an isolated Agave
`solana-test-validator` image and runs
`python -m collector.local_p0_roundtrip`. It is not started by normal
`docker compose up`.

Manifest templates are provided at:
- `deployment/localnet-pumpswap-manifest.example.json`
- `deployment/localnet-pump-manifest.example.json`

Only the active pool/mint identity needs to be supplied. The loader derives
Pump/PumpSwap global, fee, event, curve and associated-token PDAs, plus the
buyback recipient account. It derives and verifies PumpSwap pool vault ATAs.
Token-2022 base mints are admitted under the localnet extension policy
(batch 51 for PumpSwap, batch 54 for the Pump curve) with the mint's real
token program bound into the manifest and every derived ATA.

The one-shot runner:
1. Starts a fresh local validator and clones the current deployed Pump,
   PumpSwap and fee-program binaries plus the selected pool/curve state.
2. Creates an ephemeral payer and local-only setup accounts.
3. Fetches the exact HMAC StrategyInput envelope from the internal API.
4. Executes BUY and exact-quantity SELL against loopback RPC only, journaling
   each transition and requiring finalized confirmation.
5. Waits for the PAPER daemon to import the round trip, then verifies exactly
   two filled requests/fills, one closed position, one edge outcome and one
   profit score in PostgreSQL before stopping the validator.

Example invocation after filling a manifest in the repository:
```bash
docker compose --env-file deployment/.env -f deployment/docker-compose.yml \
  --profile localnet run --build --rm localnet-runner \
  --manifest /app/deployment/localnet-pumpswap-manifest.example.json --fresh \
  --quote-budget-lamports 10000000 --buy-token-amount-raw 1000000 \
  --minimum-buy-token-raw 1 --minimum-sell-quote-raw 1
```

For a single grouped run including failure injection and restart recovery, use
`bash deployment/run_p0_localnet_acceptance.sh`. The script preserves the
configured production `PAPER_ACCOUNT_ID`, creates a unique `research` account
for this acceptance run, and runs the PAPER observer only against that account.
It waits for a fresh `paper_localnet_candidate_intents` row joined to the latest
strategy observation; it does not depend on a prior `paper_decisions` row, fill
or position. The script stops the observer and runs `localnet-paper-worker`
once with `PAPER_LOCALNET_WORKER_ONCE=true`. The worker claims at most one
intent and invokes the runner with that intent's immutable venue, route
fingerprint and exact pool/curve identity. The remaining failpoint/restart
checks verify BUY recovery, exact SELL, closed-outcome restoration and
idempotency. On success, failure or interruption, an EXIT trap restores the
configured PAPER runtime to its prior running/stopped state. Test outcomes
remain in the dedicated research account and must not enter the production OOS
sample. The script does not change `deployment/.env` or enable the persistent
localnet worker.

For the intent-bound worker path, the runner selects no substitute pool:
it must find the exact route address, slot and fingerprint already stored in
the fresh candidate intent, and fails closed if the on-chain owner/layout or
dual-provider state does not match. Standalone manual fixture runs may still
use an explicit manifest. The script:

1. Executes and journals a finalized localnet BUY→SELL round trip.
2. Stops the normal PAPER daemon and runs a one-off daemon with the
   localnet-only `PAPER_P0_TEST_FAIL_AFTER_BUY_COMMIT=1` failpoint.
3. Verifies that PostgreSQL contains exactly one filled BUY, one open position,
   both reconciled journal legs, and no SELL fill, closed outcome or score.
4. Kills that one-off daemon, starts the normal PAPER daemon, and verifies it
   recovers the open BUY and commits the exact SELL.
5. Restarts the daemon a second time and checks the
   `restored_closed_outcomes` startup metric.
6. Verifies exactly two fills, one closed outcome and one profit score after
   the second restart.

The failpoint is only checked for sealed `LocalValidatorConfirmedExecution`
evidence and is not set by the normal Compose service. It cannot affect Devnet
or Mainnet execution.

The example values are small localnet test bounds, not trading parameters.
The source RPC is used only for cloning public state; the local executor
rejects non-loopback RPCs and the one-shot container has no signer other than
its ephemeral in-memory payer. The run is not a Devnet or Mainnet trade.

## Scope

The Rust PAPER daemon now polls the authenticated reconciled-journal endpoint,
pairs BUY/SELL by stable round-trip ID, verifies both finalized signatures,
account-state digests and the StrategyInput SHA-256, decodes the evidence into
sealed Rust types, re-runs the adaptive entry gate for new entries, and imports
the exact fills through the idempotent PostgreSQL ledger. A replay after a
committed BUY skips the entry gate and resumes the exact SELL; a replay after
both ledger legs are committed is a no-op, with learning restored from the
closed-outcome history.

This is now wired end to end in code, but P0 is not yet declared closed. It
still requires a successful local-validator run against cloned Pump/PumpSwap
program and pool state, plus restart/failure-injection evidence showing exactly
one BUY fill, one exact SELL fill, one closed outcome and one score in PostgreSQL.
The fixture is not a Mainnet or Devnet execution path.
