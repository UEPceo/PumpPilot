# Solana Devnet Proof-of-Work wallet-cycle test

This workflow uses the Solana Foundation-documented `devnet-pow` faucet, then sends a 1,000-lamport System Program transfer and verifies its confirmed receiver balance delta.

## One-time test-wallet setup

The Proof-of-Work faucet pays the fee-payer wallet, but its transaction itself requires a small amount of Devnet SOL for transaction fees. Therefore, create a **dedicated disposable Devnet-only fee-payer wallet**, fund it once with a small Devnet faucet amount (at least 0.0001 SOL), and store its Solana CLI keypair JSON as a GitHub Actions secret.

The secret must contain the private keypair corresponding exactly to this already-funded public address:\n\n`6tdpXFYyeNCjNhrpkPZkYhGupU6uSiDAJigZRhiSG4tk`\n\nThe workflow checks this match before making any network request. A different keypair is rejected. The secret must be named:

`DEVNET_POW_FEE_PAYER_KEYPAIR`

Its value must be the **base64 encoding of the JSON byte array** in the Solana keypair file (64 integers) for that exact address. Never use a Mainnet, personal, or Turnkey wallet. Do not paste the keypair into issues, pull requests, workflow inputs, or chat. The workflow writes it only to a permission-restricted temporary file and deletes that file when the process exits.

To create the secret value from an existing dedicated Devnet keypair file on a trusted local machine:

```bash
base64 -w 0 devnet-test-keypair.json
```

On macOS:

```bash
base64 < devnet-test-keypair.json | tr -d '\\n'
```

Use a Devnet web faucet manually for this one-time seed only. The Solana faucet page explicitly directs automated agents to the programmatic Proof-of-Work faucet rather than its web UI.

## Workflow

1. Open **Settings → Secrets and variables → Actions** in the repository.
2. Add `DEVNET_POW_FEE_PAYER_KEYPAIR` as a repository secret.
3. Open **Actions → Solana Devnet wallet-cycle smoke test → Run workflow**.
4. Enable `confirm_devnet` and run it.

The workflow installs `devnet-pow`, runs the official difficulty-3 / 0.02-SOL faucet configuration against Devnet, and then signs and broadcasts a 1,000-lamport transfer to a fresh receiver keypair. It verifies confirmation and the exact receiver balance delta.

The workflow uses only `https://api.devnet.solana.com` and verifies the Devnet genesis hash before proceeding. No Helius RPC credential is used. It never imports the PumpPilot/Turnkey wallet, trades tokens, or accesses Mainnet.

## Offline tests

```bash
python -m unittest collector.tests.test_devnet_wallet_cycle
```

A successful run proves Devnet PoW faucet access and a basic native SOL transfer. It does not prove Jupiter swaps, Pump.fun program compatibility, Turnkey signing, token-2022 fee handling, or Mainnet readiness.
