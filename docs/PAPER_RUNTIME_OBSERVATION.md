# Bounded PAPER runtime observer

The `.github/workflows/paper-runtime-observation.yml` workflow provides an on-demand, bounded execution environment for the collector API and Rust PAPER observer without introducing a VPS or always-on paid host.

## Runtime model

- A GitHub-hosted runner starts the collector API on `127.0.0.1:8080`; it is not exposed publicly.
- The workflow creates ephemeral JWT and HMAC secrets for this single runner session. They are never persisted as repository secrets or Neon rows.
- Neon is used only as PostgreSQL persistence. The runner is the temporary process host.
- A persistent research-mode PAPER account is reused between runs so candidate observations and learner history remain queryable.
- The Rust daemon restores the paper ledger and learner state, observes candidate evidence, persists decisions and reconciles closed outcomes.
- The current daemon is observation-only. It does not submit PAPER entries or exits. The workflow asserts that this run creates no fills or positions.
- No wallet signer, transaction builder, RPC transaction submission, or LIVE code path is started.

## Cost and limits

The workflow is manual-only (`workflow_dispatch`) and defaults to two minutes, with a hard maximum of four minutes. This avoids background polling and unnecessary Neon compute consumption. The observer checks at most 10 candidates per 30-second cycle, with market-context concurrency capped at 2. This deliberately trades throughput for low Neon compute and connection usage. Artifacts are retained for seven days.

## Required configuration

The only repository secret required is `PUMPPILOT_RESEARCH_DATABASE_URL`. Do not paste the connection string into source, logs, or chat. Rotate it if it has been exposed.

## What this does not solve

This workflow is a bounded observation runner, not an always-on service and not a complete PAPER trading lifecycle. A genuine PAPER lifecycle still needs exact-notional, fresh quote acquisition and fee completeness, safe simulated entry sizing, quote-backed partial/full exits, and PostgreSQL restart/replay integration tests. Jupiter's current background quotes are quote-only and have incomplete transfer-fee/transaction simulation evidence; they must not be treated as fills.

LIVE remains disabled.
