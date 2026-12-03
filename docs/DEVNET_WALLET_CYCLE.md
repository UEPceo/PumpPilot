# Ephemeral Solana Devnet wallet-cycle test

This is an isolated transaction smoke test. It generates two fresh keypairs in memory, funds only the payer with 0.1 Devnet SOL, signs and sends a 1,000-lamport System Program transfer, waits for confirmation, and verifies the receiver's exact balance delta. It does not import the PumpPilot/Turnkey wallet, store a secret, trade a token, or use mainnet.

## Required faucet configuration

The public Solana Devnet RPC at `https://api.devnet.solana.com` no longer serves `requestAirdrop` and returns HTTP 410. The workflow therefore requires a Devnet RPC provider endpoint that explicitly supports airdrops (Solana currently documents Helius, QuickNode and Triton as provider faucet options).

Add a GitHub Actions repository secret named `DEVNET_RPC_URL` containing the HTTPS Devnet RPC endpoint from that provider. Do not put the URL or API key in source code, workflow inputs, or logs. The endpoint must be for Devnet; mainnet hostnames are rejected. The normal public Devnet RPC is not used as a fallback for funding because it cannot fund accounts.

Then run **Actions → Solana Devnet wallet-cycle smoke test → Run workflow**, enable `confirm_devnet`, and start the workflow.

## Local execution

```bash
DEVNET_RPC_URL="https://YOUR-DEVNET-PROVIDER-ENDPOINT" \
PUMPPILOT_ALLOW_DEVNET_WALLET_TEST=1 \
python -m collector.devnet_wallet_cycle --run-devnet
```

Offline unit tests:

```bash
python -m unittest collector.tests.test_devnet_wallet_cycle
```

A successful transfer proves that a disposable keypair can sign a basic Solana transaction and that Devnet can accept and confirm it. It does **not** prove Jupiter swap execution, Pump.fun program compatibility, Turnkey signing, token-2022 fee handling, or mainnet readiness.
