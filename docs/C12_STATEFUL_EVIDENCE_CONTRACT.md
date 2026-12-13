# C12 — Stateful execution evidence contract

Status: validator contract implementation in PR #490; Mainnet producers are not connected. Readiness remains fail-closed unless the operator configures a trusted simulator public key and supplies all attestations. **Not an execution authorization.**

## Purpose

`assess_execution_readiness()` must validate evidence derived from one ordered stateful execution, not accept opaque identifiers or hashes supplied by a caller. The validator is not a simulator and cannot independently prove that a simulator behaved honestly. It can, however, reject internally inconsistent, altered, incomplete, or non-recomputable evidence and bind every claimed transition to exact transaction bytes and source-state provenance.

## Canonical encoding

All manifest and trace digests use UTF-8 JSON with:
- object keys sorted lexicographically;
- separators `(',', ':')`;
- `ensure_ascii=True`;
- no NaN/Infinity;
- SHA-256 over the resulting bytes, lowercase hexadecimal.

The schema version is mandatory. Unknown versions fail closed. Do not normalize, reorder, or silently repair received evidence before hashing it.

## Context manifest v1

The immutable `stateful_context_manifest` contains:
- `schema_version=1`, `cluster`, `genesis_hash`, `stateful_session_id`;
- payer, wallet owner, mint, quote mint, venue and route identifier/fingerprint;
- the complete sorted, unique route-state account address set, including writable and readonly accounts required by the compiled message and any resolved address lookup tables;
- the exact resolved Address Lookup Table mapping and its canonical digest;
- the source snapshot slot and source-state account-set digest;
- exactly two independent source RPC attestations, each carrying provider ID, HTTPS transport, Mainnet genesis hash, observed slot, observation time, the source-account-set digest, and the resolved-lookup-table digest.

The two RPC attestations establish the identity and agreement of the *source snapshot*. They are not two sequential simulators. Their provider IDs must be distinct, their genesis hashes must match Mainnet, their source slots must be within the configured tolerance, and their account-set digests must match.

## Ordered trace v1

`stateful_trace` is an array of exactly two transitions. Array order is semantic and must never be sorted by the validator:
1. BUY, `transition_index=0`;
2. SELL, `transition_index=1`.

Each transition binds:
- exact serialized transaction bytes (base64) and SHA-256 of the decoded bytes;
- the ordered account-key list reconstructed from the compiled legacy/v0 message; for v0, the validator expands each lookup index using the exact resolved ALT mapping and rejects missing, extra, duplicate or out-of-range keys; every message account must be present in the dual-observed source snapshot;
- the resolved ALT mapping digest, which must match the manifest and both source-RPC attestations;
- transaction signature/identity where available, route fingerprint and venue;
- pre/post state digests over the same declared account set;
- simulation slot and monotonic transition index;
- raw wallet token and quote balances before and after, plus exact deltas;
- fee schedule digest and all-in per-leg cost evidence: protocol, creator, LP, Block0, network, priority, rent and Jito tip, plus Token-2022 transfer-fee raw units and epoch/config provenance.

The validator parses each serialized transaction with solders, reconstructs the complete static + ALT-expanded account-key order and checks it against the trace and source snapshot. It recomputes transaction, context and trace digests, checks balance deltas, fee-schedule digest and each all-in cost component against the corresponding leg evidence, and validates fresh source attestations against the declared provider pair.

A simulator name is not proof of execution. A detached Ed25519 stateful_simulator_attestation must bind simulator ID, simulator build SHA-256, fork snapshot SHA-256, execution-trace SHA-256, session, context and trace digests, Mainnet source genesis and observation time. Its signature is verified against the operator-configured PUMPPILOT_STATEFUL_SIMULATOR_TRUSTED_PUBKEY; the public key embedded in evidence is never trusted. If this environment variable is absent, invalid or does not match the signer, readiness fails closed. This signature establishes provenance from the trusted simulator signer; it does not by itself prove the fork implementation is bug-free or that all external programs were faithfully cloned.

## Cross-transition invariants

- Both legs reference the same context manifest digest, trace digest and session ID.
- BUY post-state digest equals SELL pre-state digest.
- SELL consumes exactly the net token lot delivered by BUY; no partial, excess, or substituted quantity.
- Route-state account set, mint, owner, payer, quote mint, venue and genesis remain identical.
- Simulation slots are monotonic and bound to the source snapshot context.
- Fee schedule evidence is complete and fresh for each leg; no missing component is interpreted as zero.
- SELL observes the ATA created/established by BUY; it cannot claim a second ATA creation.
- Any missing, malformed, reordered, stale, conflicting or mismatched field returns `execution_ready=false`.

## Readiness boundary

A localnet or cloned-fork trace is labelled with its actual cluster and is research/PAPER evidence only. It cannot satisfy Mainnet genesis checks or be promoted by changing a cluster string. Mainnet readiness requires a Mainnet source manifest, independent RPC attestations for the snapshot and ALT state, parsed transaction account keys, a valid trusted simulator signature, exact stateful BUY→SELL execution evidence, and complete all-in costs. The trusted signer must be provisioned out-of-band and protected as an operational trust root.

The validator must keep source-state dual-RPC attestations separate from the single stateful simulator execution. Do not require two independent stateless RPC simulations to masquerade as one BUY→SELL sequence.

## Implementation and test matrix

The implementation must add negative tests for:
- forged opaque context/trace hashes;
- manifest or route-account mutation after hashing;
- missing/duplicate route accounts;
- altered transaction bytes or mismatched transaction hash;
- reordered/missing/extra transitions;
- BUY→SELL state discontinuity or non-exact token lot;
- incomplete per-leg costs or fee-schedule digest mismatch;
- source-provider identity/genesis/slot/account-set disagreement;
- localnet/fork evidence presented as Mainnet.

Positive fixtures must compute their manifests and traces with the same public canonicalization contract, rather than hardcoding arbitrary digest strings. Existing producers remain fail-closed until they emit this contract.
