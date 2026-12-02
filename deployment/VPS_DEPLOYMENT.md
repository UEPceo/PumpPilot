# VPS deployment runbook

## Scope and current capability

This compose stack is the first VPS deployment target. It runs PostgreSQL, ordered migrations, the authenticated collector API, the dual-provider read-only Solana collector and the existing Rust paper supervisor. The API is bound to loopback only; put a TLS reverse proxy with authentication/rate limiting in front of it before remote Android access.

Important: the Rust paper supervisor still obtains its paper ledger and market context through the internal collector API. It does not yet consume the raw Pump.fun event stream directly, generate entries from every event, or execute swaps. The stack is a deployable research/paper foundation, not a finished autonomous trading bot. LIVE signing and broadcast are absent/disabled.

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

## Start

```bash
docker compose --env-file deployment/.env -f deployment/docker-compose.yml config --quiet
docker compose --env-file deployment/.env -f deployment/docker-compose.yml up -d --build
docker compose --env-file deployment/.env -f deployment/docker-compose.yml ps
docker compose --env-file deployment/.env -f deployment/docker-compose.yml logs -f collector paper-runtime
```

The first start applies ordered SQL migrations. API and collector wait for migration completion. The Rust paper runtime waits for API health and refuses readiness if account/ledger/learner recovery fails. A failed runtime must be investigated; do not bypass reconciliation.

## Network and persistence

- PostgreSQL has no published host port.
- API is published only on `127.0.0.1:8080`; it is not directly internet-accessible.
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
docker compose --env-file deployment/.env -f deployment/docker-compose.yml up -d --build
```

Do not delete the PostgreSQL volume during upgrades. Back it up first. A deployment or restart must never arm LIVE. Keep LIVE disabled until independently reviewed execution, wallet policy, quote/fill reconciliation and positive out-of-sample net expectancy are demonstrated.
