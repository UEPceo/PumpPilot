# Solana Devnet wallet-cycle test (Phantom-funded, ephemeral keys)

This workflow avoids exporting Phantom credentials and avoids storing any wallet private key in GitHub.

## How it works

1. Start the workflow manually with `confirm_devnet=true`.
2. The runner verifies the Solana Devnet genesis hash.
3. It generates a fresh fee-payer keypair and a fresh receiver keypair in process memory.
4. It prints only the fee-payer public address in the Actions log and job summary.
5. Send **0.01 Devnet SOL** from Phantom to that address within 20 minutes. Make sure Phantom is switched to **Devnet**, not Mainnet.
6. The workflow detects the confirmed balance, signs a 1,000-lamport System Program transfer to the ephemeral receiver, confirms it, and checks the exact receiver balance delta.

## Security properties

- No Phantom recovery phrase or private key is requested.
- No wallet keypair is saved to a file, GitHub secret, artifact, cache, or repository.
- The ephemeral private key exists only in the workflow process memory and is discarded when the job ends.
- Only the public address is printed.
- The RPC endpoint is hardcoded to `https://api.devnet.solana.com` and the Devnet genesis hash is checked before funding is requested.
- No Mainnet endpoint, wallet, token swap, or trading operation is used.
- The workflow has a 20-minute funding window. If it expires, rerun it; a new address will be generated. Any SOL sent to an expired run's address is not recoverable by this workflow, so verify that the workflow is still waiting before sending.

## Run

Open **Actions → Solana Devnet wallet-cycle smoke test → Run workflow**, enable `confirm_devnet`, and start it. Open the job summary or the step log named **Generate ephemeral wallet and await Phantom funding** to copy the public address.

In Phantom, switch the network to Devnet and send 0.01 SOL to that address. Do not send Mainnet SOL.

A successful run proves only a basic Devnet native-SOL transfer. It does not prove Jupiter swaps, Pump.fun program compatibility, Turnkey signing, token-2022 fee handling, or Mainnet readiness.
