# PumpPilot Turnkey sub-organization setup

## Scope

This runbook prepares a dedicated **Devnet-only** Turnkey signer identity. It does not enable signing or broadcast. The production environment must keep:

- `PUMPPILOT_EXECUTION_CLUSTER=paper`
- `PUMPPILOT_DEVNET_SIGNING_APPROVED=false`
- `PUMPPILOT_DEVNET_PUMP_BROADCAST_APPROVED=false`
- `PUMPPILOT_DEVNET_ORCA_BROADCAST_APPROVED=false`

The runtime now requires both `TURNKEY_PARENT_ORGANIZATION_ID` and a distinct `TURNKEY_SUB_ORGANIZATION_ID`. The latter is passed to the Turnkey signer as its organization ID. A parent/root organization ID alone is rejected.

## Turnkey dashboard actions

1. In the existing parent organization, create a sub-organization named `PumpPilot-Devnet-Execution`.
2. Create the Solana wallet/account inside that sub-organization. Do not import the personal wallet or reuse the PAPER account.
3. Record the sub-organization ID, Solana public address, and the private-key ID associated with that exact address.
4. Create a dedicated **non-root API-only service user inside the sub-organization** and create its API key pair there. Do not reuse the parent/root API key pair.
5. Keep the sub-organization root user(s) separate from the service user. Root quorum can bypass policy evaluation; never put the runtime service user in the root quorum.
6. Apply both policy templates in this directory inside the sub-organization:
   - `deny_all_signing.json`
   - `deny_all_exports.json`
7. Verify the policy list and the service user's non-root status in the sub-organization dashboard before adding credentials to the runtime.

The parent organization has read-only visibility into sub-organizations after creation. Policy and user configuration must therefore be performed inside the sub-organization itself.

## Runtime bindings

Inject these values through the VPS secret manager and GitHub Actions secrets; never commit populated values or paste private keys into issues/chat:

- `TURNKEY_PARENT_ORGANIZATION_ID`: existing parent/root organization ID (guard/audit only).
- `TURNKEY_SUB_ORGANIZATION_ID`: dedicated Devnet sub-organization ID.
- `TURNKEY_API_PUBLIC_KEY` and `TURNKEY_API_PRIVATE_KEY`: API key pair belonging to the non-root service user in that sub-organization.
- `TURNKEY_PRIVATE_KEY_ID`: the private-key ID for the dedicated Devnet wallet.
- `TURNKEY_SOLANA_PUBLIC_KEY`: the Solana address derived from that exact private key.
- `TURNKEY_DEVNET_PUMP_ACCOUNT_ID`: a dedicated opaque PumpPilot Devnet account-binding UUID. Generate a new UUID (for example with `uuidgen`), store it as a secret, and use the same value in the VPS and GitHub Actions. This is not a Turnkey wallet/account resource ID and must not equal the PAPER account UUID.
- `TURNKEY_PAPER_ACCOUNT_ID`: separate PAPER account binding only; it is not used by Devnet signing.

The signer preflight checks the Turnkey-derived public key against `TURNKEY_SOLANA_PUBLIC_KEY`, the sub-organization ID against the parent ID, and the requested PumpPilot account UUID against `TURNKEY_DEVNET_PUMP_ACCOUNT_ID`. A mismatch fails closed.

## Signing remains disabled

The policy templates explicitly deny signing and export. The signer also requires the separate Devnet approval flag and Devnet execution-cluster binding, and it returns signed payloads without broadcasting.

For wallet identity validation without signing, dispatch `PumpPilot Turnkey Devnet signer-to-finality validation` with `confirm_devnet_turnkey=false` (the default). The read-only job checks the sub-organization binding and derived public key and must report `transactions_signed=0` and `transactions_broadcast=0`. Do not set the confirmation input to true while signing is meant to remain disabled: that separate job signs and broadcasts a zero-value Memo transaction. The Devnet Orca operation battery can broadcast test swaps and must also remain untriggered.

The unsigned `live-order-preflight`, the read-only Turnkey preflight, and the bounded read-only dual-RPC observation workflow are the permitted validation paths while these controls remain disabled.

## Acceptance checklist

- [ ] Parent and sub-organization IDs are different.
- [ ] Runtime API key pair belongs to a non-root service user in the sub-organization.
- [ ] Wallet public address matches `TURNKEY_SOLANA_PUBLIC_KEY`.
- [ ] `TURNKEY_PRIVATE_KEY_ID` belongs to that same wallet.
- [ ] `TURNKEY_DEVNET_PUMP_ACCOUNT_ID` is separate from the PAPER account ID.
- [ ] Both deny policies are present in the sub-organization.
- [ ] Signer preflight reports the expected wallet and Devnet account binding.
- [ ] Signing and broadcast approval flags remain false.
