# Pump/PumpSwap Devnet execution

This is an opt-in, server-side Devnet-only integration path. It is separate from the Orca runner, PAPER ledger and any Mainnet execution. All flags remain disabled by default.

## Required server configuration

- `PUMPPILOT_INTERNAL_DEVNET_SECRET` — dedicated HMAC secret for the Devnet routes, different from the PAPER secret (audit §6 F3). Devnet routes answer 503 until it is set.
- `PUMPPILOT_DEVNET_PUMP_RUNNER_ENABLED=true`
- `PUMPPILOT_EXECUTION_CLUSTER=devnet`
- `PUMPPILOT_DEVNET_SIGNING_APPROVED=true`
- `PUMPPILOT_DEVNET_PUMP_BROADCAST_APPROVED=true` only for an explicitly approved Devnet test
- `PUMPPILOT_DEVNET_RPC_URL_A` and `PUMPPILOT_DEVNET_RPC_URL_B`: independent HTTPS Devnet RPC providers
- `TURNKEY_DEVNET_PUMP_ACCOUNT_ID`: dedicated disposable Devnet Turnkey account; never reuse a PAPER or Mainnet wallet/account

The API routes are HMAC-authenticated internal endpoints, not Android/public routes:

- `POST /internal/v1/devnet/pump/plan` (compiles an unsigned-only plan; no signing or broadcast)\n- `POST /internal/v1/devnet/pump/swap`
- `POST /internal/v1/devnet/pump/executions/{execution_id}/recover`

The current plan compiler supports WSOL-quoted Pump and PumpSwap v2 trades. It compiles the pinned instruction from the exact account map, venue, leg, raw amounts and recent blockhash. It returns an unsigned-only plan plus a journal request bound to the same account-evidence manifest. The swap request then includes that plan, its matching journal request and the boolean `confirm_devnet_execution`. The plan must include the expected account addresses, owners and SHA-256 digests for the base mint, WSOL quote mint, curve/pool, global config, fee config, the user's required token accounts, the curve base vault for Pump, and an allowlisted buyback recipient. PumpSwap additionally requires both pool vaults and the user's base/quote ATAs. The runner fetches all listed accounts independently from both RPCs and requires identical bytes, expected owners and a bounded slot spread before Turnkey signing. PumpSwap pool/vault layouts are decoded and bound to the exact mints and pool authority.

The runner then validates the unsigned transaction against the pinned Pump/PumpSwap instruction guard, signs through the Devnet-only Turnkey wrapper, verifies the signed message is unchanged, simulates on both RPCs, and only broadcasts after both explicit request confirmation and the server-side approval flag. Preflight is enabled and RPC retries are disabled. An ambiguous send is journaled as unknown and recovery only checks signature status/finality; it never blindly rebroadcasts.

Every execution is written to the append-only `devnet_pump_executions` and `devnet_pump_execution_events` tables. Devnet receipts never create PAPER fills or train the PAPER learner. A successful one-leg swap is not a round trip; run the reverse SELL only from the exact finalized token balance delta and persist it as a separate idempotent execution.

## Safety boundary

Do not enable these flags until a disposable Devnet wallet, known test pool, exact account evidence, two independent RPCs and explicit operator approval are available. Never set the cluster to Mainnet. The runner has no Mainnet path and must not be used as evidence of strategy profitability or LIVE readiness.
