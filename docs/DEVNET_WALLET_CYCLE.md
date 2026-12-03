# Solana Devnet fee-payer smoke test (Phantom-funded, ephemeral key)

This workflow tests that a newly generated disposable Devnet account can pay one Solana network fee. It does not create the persistent bot wallet.

## How it works

1. Start the workflow manually with confirm_devnet=true.
2. Keep the prefilled refund address equal to your own Phantom public address. It is a public address, never a secret.
3. The runner verifies the Solana Devnet genesis hash.
4. It generates a fresh fee-payer keypair in process memory and publishes only its public address to the live Actions log and the job summary.
5. Send 0.01 Devnet SOL from Phantom to that temporary address within 20 minutes.
6. The runner obtains the exact fee for a simple System Program transfer, sends the funded balance minus that fee back to your configured Phantom address, and verifies the transaction fee, refund delta and zero remaining balance on the ephemeral payer.

## Security and fund handling

- Never send Mainnet SOL. Only Solana Devnet is accepted.
- No Phantom recovery phrase or private key is requested.
- No ephemeral private key is saved to a file, GitHub secret, artifact, cache or repository.
- The ephemeral private key exists only in runner memory and is discarded after the job.
- The test returns the funds to the configured Phantom address minus the measured network fee. If the refund transaction fails, stop and inspect the workflow before rerunning; do not send additional funds.
- The address expires with that exact workflow run. Never send to an address from an old or completed run.

## Run

Open Actions → Solana Devnet wallet-cycle smoke test → Run workflow. Enable confirm_devnet. Keep the prefilled refund address as your Phantom public address unless you deliberately want to refund to a different Devnet address. Start the run, open the active job, expand the “Generate ephemeral wallet and publish funding address to live log” step, and copy the address from its live log output. The same address is also recorded in the job summary after the step finishes.

In Phantom, switch to Solana Devnet and send 0.01 SOL to that address. The workflow will pay the network fee and refund the remainder.

A successful run proves only that the disposable account can pay one native-SOL network fee on Devnet. It does not prove Jupiter swaps, Pump.fun execution, Turnkey signing, token-2022 fee handling or Mainnet readiness. It is not a persistent bot fee wallet.
