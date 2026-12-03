# Ephemeral Solana Devnet wallet-cycle test

This is a deliberately isolated transaction smoke test. It generates two fresh keypairs in memory, requests 0.1 Devnet SOL from the public faucet, signs and sends a 1,000-lamport System Program transfer, waits for confirmation, and verifies the receiver's balance delta. It does not import the PumpPilot/Turnkey wallet, store a secret, trade a token, or use mainnet.

Run from the repository root:

```bash
PUMPPILOT_ALLOW_DEVNET_WALLET_TEST=1 python -m collector.devnet_wallet_cycle --run-devnet
```

The test is opt-in because it depends on the public faucet and Devnet RPC. Unit tests run without network access:

```bash
python -m unittest collector.tests.test_devnet_wallet_cycle
```

A successful transfer proves that a disposable keypair can sign a basic Solana transaction and that Devnet can accept and confirm it. It does **not** prove Jupiter swap execution, Pump.fun program compatibility, Turnkey signing, token-2022 fee handling, or mainnet readiness.
