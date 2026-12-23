# VPS deployment runbook

## Scope and current capability

This compose stack is the first VPS deployment target. It runs PostgreSQL, ordered migrations, the authenticated collector API, the dual-provider read-only Solana collector and the existing Rust paper supervisor. The API is bound to loopback only; put a TLS reverse proxy with authentication/rate limiting in front of it before remote Android access.

Important: the Rust paper supervisor still obtains its paper ledger and market context through the internal collector API. It does not yet consume the raw Pump.fun event stream directly, generate entries from every event, or execute swaps. The stack is a deployable research/paper foundation, not a finished autonomous trading bot. LIVE signing and broadcast are absent/disabled.

The current VPS Compose deployment uses its persistent local PostgreSQL volume as the operational source of truth. The manual GitHub Actions observation workflow uses `PUMPPILOT_RESEARCH_DATABASE_URL`, which is a separate research database and is not replicated to the VPS. Its event-quorum evidence is useful for provider validation but does not prove that the VPS database or PAPER ledger has the same rows. Do not merge the two datasets or count localnet acceptance results as production OOS outcomes. Any move to Neon must be a separately backed-up, verified migration with an explicit single-writer cutover; do not point both runtimes at divergent databases.

## Requirements

- Linux VPS with Docker Engine and Docker Compose v2.
- Persistent disk and backups for the PostgreSQL volume.
- Two independent Solana RPC providers, each with HTTPS and WSS endpoints.
- Existing paper account UUID. The stack intentionally does not create an account or enable trading on first boot.

## Configure

```bash
git clone https://github.com/UEPceo/PumpPilot.git
cd PumpPilot
mkdir -p deployment
cp deployment/.env.example deployment/.env
chmod 600 deployment/.env
openssl rand -hex 32
```

Set independent random values for `PUMPPILOT_JWT_SECRET` and `PUMPPILOT_INTERNAL_PAPER_SECRET`; set a long URL-safe database password, both independent RPC endpoint pairs, and an existing `PAPER_ACCOUNT_ID`. Do not reuse provider hosts. Do not put private keys, seed phrases or Turnkey API credentials in this file. For production, inject secrets from the VPS secret manager rather than storing them in the checkout.

## Configured RPC pair health

Market context, capital-flow health and learning-calibration readiness are evaluated against exactly the two provider IDs configured by `SOLANA_PROVIDER_A_ID` and `SOLANA_PROVIDER_B_ID`. Historical provider rows such as a retired Helius feed remain in the database for audit, but cannot accidentally block or satisfy the active pair. Both configured feeds must be registered, enabled, connected, unblocked and have a fresh heartbeat for the event-quorum gate to open. A missing, duplicate, stale or integrity-blocked provider keeps the gate closed.

That "both healthy" rule is the *gate*, not the *reconciliation* rule. Reconciling one provider's latch needs only the *peer* provider healthy (see "Mainnet RPC integrity reconciliation" below); if both are latched, use `--allow-blocked-peer` as documented in [PAPER_VPS_RECOVERY.md](../docs/PAPER_VPS_RECOVERY.md#3-reconcile-the-solana-public-integrity-latch). Demanding both healthy before reconciling either is impossible while a latch exists.

The VPS example uses `publicnode` (PublicNode) and `solana-public` (Solana Foundation `api.mainnet-beta.solana.com`). The ID `solana-public` is not PublicNode. Keep these IDs on the hosts named below.

## Mainnet RPC integrity reconciliation

If one mainnet RPC has an integrity latch from a historical slot regression, do not clear `integrity_blocked` manually. After deploying the current collector and confirming the *peer* provider is healthy (the target may be latched), run:

```bash
docker compose --env-file deployment/.env -f deployment/docker-compose.yml exec -T collector python -m collector.reconcile_provider_quorum --provider-id solana-public
```

The command independently calls `getSlot` with `confirmed` commitment on both configured HTTPS RPCs, requires distinct provider IDs and hostnames, fresh heartbeats, both provider checkpoints caught up to their high-water slots, and a maximum 32-slot gap. It only clears a target latch caused solely by `provider_slot_regression` inside a database transaction after every check passes. A `manual_integrity_hold` or unknown alert type is never auto-cleared and requires separate review. The integrity alert stores a SHA-256-linked evidence record with provider IDs, hostnames and verified slots. Any missing or inconsistent evidence exits without changing the latch.

This validates provider slot integrity; the separate `real-data-dual-rpc-observation` workflow must still demonstrate matching decoded on-chain events from both sources before the feed is accepted as event quorum.

## Dedicated Turnkey Devnet wallet

Follow [TURNKEY_SUBORGANIZATION.md](TURNKEY_SUBORGANIZATION.md) before configuring any signer credentials. The runtime requires a distinct parent/sub-organization pair and a non-root API-only service user in the sub-organization. The service user's API key pair must be created inside that sub-organization; the signer refuses to use the parent organization as its signing organization.

Bind `TURNKEY_SOLANA_PUBLIC_KEY` and `TURNKEY_PRIVATE_KEY_ID` to the same Solana wallet created in the sub-organization. Bind `TURNKEY_DEVNET_PUMP_ACCOUNT_ID` to the dedicated PumpPilot Devnet account. Keep `TURNKEY_PAPER_ACCOUNT_ID` separate; it is not the Devnet signing account.

Apply the deny-signing and deny-export policies from `deployment/turnkey/policies/` inside the sub-organization. Root quorum can bypass policy evaluation, so the runtime API user must not be a root user. Keep all Devnet signing and broadcast approval flags false. The manual Devnet signer and swap workflows can sign or broadcast transactions when explicitly confirmed; they are not unsigned preflight tests.

## Free RPC provider setup

Paper observation uses two keyless operators. No API key is required for the defaults. A Helius or Alchemy free-signup URL can replace either provider later by editing `deployment/.env`; do not commit the key. Quorum stays two independent providers.

Measured from the development VM on 2026-12-08, not from the VPS:

| Endpoint | getSlot | getTransaction | getAccountInfo | getTokenLargestAccounts | WebSocket |
| --- | --- | --- | --- | --- | --- |
| `https://solana-rpc.publicnode.com` | 200 in 42–78 ms (3 samples) | 200 in 50 ms | 200 in 45 ms | HTTP 403 `Request blocked` (about 3 s) | `slotSubscribe` delivered 96 slots in 20 s. Pump `logsSubscribe` mentions: 0 logs in 20 s confirmed and 12 s processed. Token-program mentions: 1845 logs, first at 777 ms. Unfiltered logs: 1695 in about 6 s. |
| `https://api.mainnet-beta.solana.com` | 200 in 75–84 ms (3 samples) | 200 in 90 ms | 200 in 74 ms | HTTP 429 `Too many requests for a specific RPC call` in 78 ms | Pump `logsSubscribe` mentions: 180 logs and a slot notification in 594 ms. |
| `https://api.mainnet.solana.com` | 200 in 65–92 ms | 200 in 76 ms | 200 in 131 ms | HTTP 429, same method limit, in 54 ms | Pump mentions: 180 logs in 514 ms. Same operator as `api.mainnet-beta.solana.com`, so it is not a second provider. |
| `https://solana.drpc.org` | HTTP 403 `error code: 1010` | same | same | same | WebSocket closed immediately (`ConnectionClosedError`). |

`getTokenLargestAccounts` is fail-closed on both selected providers today. Holder sampling backs off instead of retrying that method. It does not authorize entries by itself.

Set `deployment/.env` before `deployment/apply_vps_update.sh`. The update script accepts only `publicnode` plus `solana-public`.

```
SOLANA_PROVIDER_A_ID=publicnode
SOLANA_PROVIDER_A_HTTP=https://solana-rpc.publicnode.com
SOLANA_PROVIDER_A_WS=wss://solana-rpc.publicnode.com
SOLANA_PROVIDER_A_BEARER_TOKEN=
SOLANA_PROVIDER_B_ID=solana-public
SOLANA_PROVIDER_B_HTTP=https://api.mainnet-beta.solana.com
SOLANA_PROVIDER_B_WS=wss://api.mainnet-beta.solana.com
SOLANA_PROVIDER_B_BEARER_TOKEN=
```

The hosts must stay different. HTTP pacing defaults to 1.5 s between calls to one provider and a 60 s cooldown after HTTP 429. Do not treat either free endpoint as an uninterrupted feed.

### Optional third provider: Alchemy as tiebreaker / witness

Alchemy (provider C) is optional. Without `SOLANA_PROVIDER_C_*` the VPS
deploys exactly the same: the quorum stays the two providers above and
nothing else changes. With them set, the collector registers the
tiebreaker row (`endpoint_label='alchemy-tiebreaker'`) at startup and
the tiebreak/witness paths become available: one `getTransaction` when
A/B disagree on a signature, and an optional `--witness-provider
alchemy` third `getSlot` reading during reconciliation. See
`docs/ALCHEMY_TIEBREAKER.md` for the role, the CU budget (hard cap
`SOLANA_PROVIDER_C_MONTHLY_CU_BUDGET`, default 5,000,000 CU/month) and
how to read consumption. The key lives only in `deployment/.env`, never
in the repo. Promoting C to a member of the pair is not supported by
`apply_vps_update.sh` (it accepts only `publicnode` plus
`solana-public`).

```
SOLANA_PROVIDER_C_ID=alchemy
SOLANA_PROVIDER_C_HTTP=https://solana-mainnet.g.alchemy.com/v2/<key>
SOLANA_PROVIDER_C_MONTHLY_CU_BUDGET=5000000
```

The collector Compose defaults are deliberately conservative: two HTTP workers, a 200-item in-memory decode queue, durable retry batches of twenty every 15 seconds, a 15-minute retry age, and a 60%/25% queue high/low watermark. Durable retries pause while fresh websocket work is backlogged. Pending raw rows older than 48 hours are marked `expired` (migration 062) in batches of 250 and retained for a further 48-hour audit window before deletion; other terminal rows older than 48 hours are deleted in batches of 500. Token-risk sampling is limited to one mint per refresh cycle. Shutdown allows up to 180 seconds to drain queued work. These values preserve RPC headroom; do not increase concurrency or shorten provider pacing until observed request-unit and 429 telemetry justifies it. Raw notifications remain persisted even when they are not hydrated immediately.

### Collector knobs: `.env.example` vs Compose vs code defaults

Three sources can set a collector knob, and they have not always agreed.
Precedence is: value in `deployment/.env` (interpolated by Compose) >
Compose `:-default` > code default. A knob that Compose never passes can
only ever take the code default, whatever `.env.example` says.

| Knob | `deployment/.env.example` | Compose default | Code default | Actually runs when `.env` is copied from the example |
| --- | --- | --- | --- | --- |
| `COLLECTOR_PENDING_RETRY_BATCH_SIZE` | 20 | 20 | 20 | 20 (PR #356; Compose used to default to 2, which silently overrode the code default) |
| `COLLECTOR_PENDING_EXPIRY_HOURS` / `COLLECTOR_PENDING_EXPIRY_BATCH` | 48 / 250 | 48 / 250 (now passed through) | 48 / 250 | 48 / 250 (Compose passes the configured safe batch) |
| `TOKEN_RISK_REFRESH_SECONDS` | 180 | 60 | 180 | 180 from the example; 60 only when the variable is unset in `.env` |
| `COLLECTOR_SLOT_REGRESSION_TOLERANCE_SLOTS` | — (not listed) | — (not passed) | 32 | 32; a slot dip of 32 or fewer slots never latches `integrity_blocked` (PR #353) |
| `COLLECTOR_MAX_HTTP_CONCURRENCY`, `COLLECTOR_MAX_PENDING_DECODE`, `COLLECTOR_PENDING_RETRY_INTERVAL_SECONDS`, `COLLECTOR_PENDING_MAX_AGE_SECONDS`, `COLLECTOR_SHUTDOWN_GRACE_SECONDS`, `TOKEN_RISK_BATCH_SIZE`, `COLLECTOR_RPC_MIN_INTERVAL_SECONDS`, `COLLECTOR_RPC_429_COOLDOWN_SECONDS` | as in example | same as example | same | as in example |

When adding a knob, add it in all three places (`.env.example`, Compose
`environment:`, code default) or document why one source is deliberately
absent. The standalone `docker-compose.collector.yml` / `.env.collector.example`
at the repo root are a separate dev path and still default the retry batch
to 2; they are not the VPS deployment.

## Safe update of an existing VPS deployment

After the relevant PRs have merged to `main`, the existing VPS checkout can be updated with one guarded command:

```bash
cd /opt/PumpPilot && bash deployment/apply_vps_update.sh
```

The script refuses to run outside the `main` branch or with a dirty working tree, requires `deployment/.env` permissions no broader than 0600, checks free space on the checkout, PostgreSQL volume and backup filesystem, and creates a verified custom-format PostgreSQL backup under `/var/backups/pumppilot/` before any schema change. Backups rotate on every run (`deployment/backup_rotation.sh`): before writing, old copies are pruned to `PUMPPILOT_BACKUP_KEEP_COUNT - 1` (default keep 2 total, range 2–10) within `PUMPPILOT_BACKUP_MAX_GIB` (default 20 GiB), and again to the full keep count after the new backup verifies; the newest existing backup is never deleted, so a failed dump still leaves one verified copy. Unrotated backups accumulated 25 GB and helped fill the disk on 2026-12-16; see `docs/DATA_RETENTION.md`. Disk preflight is two rules, and it was the second one that blocked the 2026-12-09 deployment: at least 5 GiB free on each of the checkout, backup and PostgreSQL-volume filesystems, **and** the backup filesystem must hold the full logical database size plus 5 GiB free before the backup starts (custom-format dumps are compressed, but no compression ratio is assumed). On 2026-12-09 the VPS had 45 GiB free on a 96 GiB disk against a 47 GiB database, about 4.4 GiB short. It validates Compose, applies ordered migrations, then rebuilds and recreates only the API, collector and PAPER runtime. It verifies migrations 052–063 and 065 (including 057 mint-extension controls, 062 pending-row expiry and 065 live arming audit), the raw `received_at` and decoded `observed_at` indexes, the absence of `idx_collector_raw_retry_fair` (dropped by migrations 124/135), the Jupiter transaction-hash columns and integrity constraint, the localnet queue and PAPER risk constraints, API health, required running services, the configured account's durable LIVE control remains `disabled`, PAPER-only execution cluster and Devnet signing/broadcast/runner flags. It also reports the configured PAPER account's pause/freeze state, recent integrity/freeze reasons, open positions, fills and closed outcomes; it never unfreezes or replaces an account.

It reports the exact decoded-event quorum for `publicnode` + `solana-public` over the last ten minutes. A zero count is a warning, not a success condition; event quorum still has to be observed before entry gates can open. The script never clears an RPC integrity latch, starts the localnet acceptance worker, signs a transaction or broadcasts anything. Do not bypass a failed preflight or rerun blindly; inspect its exact failure first.

## Start

```bash
docker compose --env-file deployment/.env -f deployment/docker-compose.yml config --quiet
# Build each shared tag once (one representative service per tag),
# then recreate with --no-build. Never `up --build` a subset: a
# dependency rebuild can move pumppilot-collector:latest after
# collector was recreated and split api/collector image IDs
# (deploy #706). migrate has no pull_policy=build for this reason,
# so skipping the explicit build can run stale migrations.
docker compose --env-file deployment/.env -f deployment/docker-compose.yml build --no-deps collector paper-runtime
docker compose --env-file deployment/.env -f deployment/docker-compose.yml run --no-build --rm migrate
docker compose --env-file deployment/.env -f deployment/docker-compose.yml up -d --no-build api collector paper-runtime
docker compose --env-file deployment/.env -f deployment/docker-compose.yml ps
docker compose --env-file deployment/.env -f deployment/docker-compose.yml logs -f collector paper-runtime
```

The API and collector image entrypoint applies ordered SQL migrations before the service process starts, including when Compose reuses an older one-shot migrate container. The first boot after the raw-table indexes can take tens of minutes; the API health check allows that startup and becomes healthy as soon as `/health` responds. The Rust paper runtime waits for API health and refuses readiness if account/ledger/learner recovery fails. A failed runtime must be investigated; do not bypass reconciliation. Terminal raw notifications older than 48 hours are deleted in small batches. Pending rows older than 48 hours are first marked `expired` (migration 062), then retained for another full 48-hour terminal-retention interval measured from `last_decode_attempt_at` before deletion. This preserves an auditable expiry window. Retry rows are reprocessed in batches of 20 until their attempts are exhausted.

## PAPER localnet worker (opt-in, disabled by default)

Migration 072 adds the independent `paper_localnet_candidate_intents` queue.
The Rust candidate observer persists the latest strategy observation first,
then enqueues an intent only when the exact PumpSwap quote/economics and
dual-RPC route identity checks pass. This does not create a PAPER decision,
position or fill. A newer WATCH/Reject, stale observation, changed account
state, route mismatch or invalid StrategyInput digest revokes the intent.

The worker claims only this intent queue. The runner revalidates the newest
observation, account state, StrategyInput digest, pool, route fingerprint and
exact raw BUY/SELL amounts. It clones public Pump/PumpSwap accounts from the
configured HTTPS source RPC into an isolated `solana-test-validator`, then
builds and executes the PumpSwap BUY and exact-quantity SELL only against
`127.0.0.1` with an ephemeral payer. The remote RPC is a read-only clone
source; no transaction is sent to Mainnet.

Each intent receives a separate fresh ledger at
`PAPER_LOCALNET_LEDGER_ROOT/<intent-uuid>`. The default root is
`/data/localnet/intents`, inside the persistent `pumppilot-localnet` volume.
The runner is invoked with `--fresh`; it must never reuse another intent's
pool snapshot. Ledgers are retained for audit/reconciliation, so define and
apply a retention policy before sustained use.

The worker is not part of normal startup. It is under the `localnet` Compose
profile and additionally requires `PAPER_LOCALNET_WORKER_ENABLED=true`.
Leave it false unless deliberately running a controlled localnet acceptance.
`PAPER_LOCALNET_LEDGER_ROOT` may be set explicitly, but must point to an
absolute directory on persistent storage.

The existing Rust importer remains the only PAPER fill writer for this path.
It imports only after both BUY and SELL are finalized, journaled and
reconciled, and then applies the strategy/ledger gates. This is localnet
PAPER simulation evidence only; it does not set Mainnet `execution_ready`,
authorize signing, or grant LIVE permission. Token-2022 is still unsupported
in this localnet path.

Before any VPS acceptance, confirm that the ongoing cleanup and account
reconciliation have completed, verify that migration 072 is present, and
inspect the frozen/paused PAPER account state. Do not enable the worker merely
because the code has merged. Keep the worker disabled until an explicit,
bounded acceptance procedure is authorized.

## Devnet Orca runner (opt-in, disabled by default)

The API now has HMAC-authenticated internal endpoints for the Orca Devnet runner and restart recovery. They are not Android/public routes and are disabled unless all server-side gates are configured.

- `PUMPPILOT_INTERNAL_DEVNET_SECRET` — a dedicated HMAC secret for the Devnet routes, different from the PAPER secret (audit §6 F3). Devnet routes answer 503 until it is set.
- `PUMPPILOT_DEVNET_ORCA_RUNNER_ENABLED=true`
- `PUMPPILOT_EXECUTION_CLUSTER=devnet`
- `PUMPPILOT_DEVNET_SIGNING_APPROVED=true`
- Two independent HTTPS endpoints in `PUMPPILOT_DEVNET_RPC_URL_A` and `PUMPPILOT_DEVNET_RPC_URL_B`
- Dedicated disposable Devnet Turnkey wallet credentials injected through the VPS secret manager: `TURNKEY_API_PUBLIC_KEY`, `TURNKEY_API_PRIVATE_KEY`, `TURNKEY_PARENT_ORGANIZATION_ID`, `TURNKEY_SUB_ORGANIZATION_ID`, `TURNKEY_PRIVATE_KEY_ID`, `TURNKEY_SOLANA_PUBLIC_KEY`, `TURNKEY_DEVNET_PUMP_ACCOUNT_ID`. See [TURNKEY_SUBORGANIZATION.md](TURNKEY_SUBORGANIZATION.md).

Broadcast has a separate gate: `PUMPPILOT_DEVNET_ORCA_BROADCAST_APPROVED=true`, plus an explicit `confirm_devnet_execution=true` on the HMAC-authenticated server request. Leave this false until the unsigned plan, pool, vaults, token mints and signed simulation have been independently reviewed. A request without both broadcast gates can sign and simulate but will not submit a transaction.

Internal routes:
- `POST /internal/v1/devnet/orca/swap` — HMAC-authenticated plan execution.
- `POST /internal/v1/devnet/orca/executions/{execution_id}/recover` — read-only restart recovery; never broadcasts.

The execution journal is stored in PostgreSQL migration 039, separate from PAPER and LIVE. Devnet swaps do not create PAPER fills or learner outcomes. Do not use Mainnet RPCs or a wallet holding real funds. Mainnet signing/broadcast remains disabled.

## Network and persistence

- PostgreSQL has no published host port.
- API is published only on `127.0.0.1:8080`; it is not directly internet-accessible.
- **TLS reverse proxy: not present (open, audit E1; blocks #334).** There is no
  reverse-proxy service in this repo and no TLS termination in front of the
  API, so the configured Android endpoint is unreachable in practice. A proxy
  added later must provide: TLS termination, WSS upgrade for the graph/lab
  streams, authentication and rate limiting, and it must keep the internal
  routes (`/internal/*`, HMAC-only) blocked even though they require HMAC.
  Which proxy (Caddy, nginx, or Tailscale serve) and where its certificate
  comes from is still an open design decision — there is no domain for this
  VPS in the repo — so this runbook documents the requirement instead of
  prescribing an implementation. Do not expose the plain HTTP port publicly
  as a workaround.
- RPC credentials remain in the collector environment and are not passed to Android.
- PostgreSQL persists in the named `pumppilot-postgres` volume. Configure encrypted off-host backups and test restores.
- Restrict SSH, firewall all unused ports, keep Docker/host patched, and use a TLS reverse proxy before pairing Android devices.

## Operational checks

- `GET /health` must succeed locally.
- Both providers must be connected and their integrity state unblocked in PostgreSQL.
- Inspect collector logs for reconnect loops, queue backpressure, decode failures and provider disagreement.
- Confirm paper runtime startup reports `mode=paper_only`; confirm ledger and learner state recover.
- Record ingest lag, event gaps, duplicate rate, provider agreement, CPU/RAM, disk growth and DB backup status.
- Run the real-market replay against a fixed dataset and retain the dataset hash and reports.

## Shutdown / upgrade

```bash
docker compose --env-file deployment/.env -f deployment/docker-compose.yml stop paper-runtime collector api
docker compose --env-file deployment/.env -f deployment/docker-compose.yml build --no-deps collector paper-runtime
docker compose --env-file deployment/.env -f deployment/docker-compose.yml run --no-build --rm migrate
docker compose --env-file deployment/.env -f deployment/docker-compose.yml up -d --no-build api collector paper-runtime
```

Do not delete the PostgreSQL volume during upgrades. Back it up first. A deployment or restart must never arm LIVE. Keep LIVE disabled until independently reviewed execution, wallet policy, quote/fill reconciliation and positive out-of-sample net expectancy are demonstrated.
