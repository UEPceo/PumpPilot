# Continuous PAPER research with localnet execution

This is an opt-in parallel runtime. It does not replace, restart, unpause, or change the configured production PAPER_ACCOUNT_ID.

## Start

After deploying the current main branch and applying migrations through 075:

    bash deployment/start_paper_research.sh

The script creates and persists PAPER_RESEARCH_ACCOUNT_ID in the VPS-only deployment/.env, provisions an isolated research account with the schema's bounded default PAPER risk policy, verifies it is distinct from the existing account, and starts only:

- paper-runtime-research: continuous PAPER observer for the research account.
- localnet-paper-worker-research: continuous intent consumer, polling every 10 seconds.

The worker only claims fresh, strategy-approved, venue-bound intents for its own account. It executes each accepted round trip against a per-intent loopback solana-test-validator ledger. The worker's result contract requires cluster=localnet and broadcast_target=127.0.0.1. Its source RPC is read-only market/account-state input; it is not a transaction broadcast destination.

## Safety and semantics

- The existing paper-runtime and PAPER_ACCOUNT_ID are left untouched.
- The research account is separate, and its own pause/freeze state is checked before the worker claims intents.
- No Mainnet signing, transaction broadcast, wallet key, or LIVE control is enabled.
- An empty intent queue is a healthy idle state; it does not mean an operation has been executed.
- A queued intent, worker completion, localnet round trip, PAPER ledger fill, and reconciled closed outcome are distinct states. Verify all of them separately.
- This is an execution-path acceptance harness, not proof of Mainnet execution readiness or positive trading expectancy.
- The script is idempotent. If the persisted research account is already paused/frozen, it refuses to unpause it implicitly.
