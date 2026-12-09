"""Opt-in worker for fresh, explicitly authorized PAPER decisions.

The worker launches only the isolated localnet round-trip runner. The source RPC
is used by that runner to clone public accounts; all signed transactions are
broadcast to its loopback solana-test-validator.
"""
from __future__ import annotations

import asyncio
import json
import os
import sys
from uuid import UUID

import asyncpg


def _required_account_id() -> UUID:
    try:
        return UUID(os.environ.get("PAPER_ACCOUNT_ID", ""))
    except (ValueError, TypeError):
        raise RuntimeError("PAPER_ACCOUNT_ID_must_be_an_existing_UUID") from None


async def _enqueue_latest_authorized(pool: asyncpg.Pool, account_id: UUID) -> int:
    """Queue only decisions explicitly bound to a verified PumpSwap execution route.

    Jupiter-derived PAPER decisions must not be replayed through the separate
    Pump/PumpSwap fixture: venue mismatch would invalidate the experiment.
    Until the strategy decision persists this exact route-binding contract,
    the worker fails closed and queues nothing.
    """
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """WITH latest_observation AS (
                   SELECT DISTINCT ON (o.mint)
                          o.account_id,o.mint,o.observation_id,o.action,o.observed_at_ms
                   FROM paper_strategy_observations o
                   WHERE o.account_id=$1
                   ORDER BY o.mint,o.observed_at_ms DESC,o.created_at DESC,o.observation_id DESC
               ),
               latest AS (
                   SELECT d.decision_id,d.account_id,d.mint,d.action,d.created_at,d.evidence,
                          o.observed_at_ms
                   FROM latest_observation o
                   JOIN paper_decisions d
                     ON d.account_id=o.account_id AND d.mint=o.mint
                    AND d.evidence->>'candidate_observation_id'=o.observation_id
                    AND d.action=o.action
                   JOIN paper_accounts a ON a.account_id=d.account_id
                   WHERE d.account_id=$1
                     AND a.paused=FALSE AND a.entries_frozen=FALSE
                     AND o.action IN ('EnterPaper','EnterPaperResearch')
               ),
               eligible AS (
                   SELECT decision_id,account_id,mint
                   FROM latest
                   WHERE jsonb_typeof(evidence)='object'
                     AND evidence->'execution_route'->>'venue'='pumpswap'
                     AND evidence->'execution_route'->>'verified'='true'
                     AND evidence->'strategy_route'->>'venue'='pumpswap'
                     AND evidence->'strategy_route'->>'verified'='true'
                     AND created_at >= now()-interval '120 seconds'
                     AND created_at <= now()
                     AND to_timestamp(observed_at_ms / 1000.0) >= now()-interval '120 seconds'
                     AND to_timestamp(observed_at_ms / 1000.0) <= now()
                   ORDER BY created_at ASC
                   LIMIT 5
               )
               INSERT INTO paper_localnet_worker_jobs
                   (decision_id,account_id,mint,round_trip_id)
               SELECT decision_id,account_id,mint,
                      'p0-' || replace(decision_id::text,'-','')
               FROM eligible
               ON CONFLICT DO NOTHING
               RETURNING job_id""",
            account_id,
        )
    return len(rows)


async def _claim_one(pool: asyncpg.Pool, account_id: UUID) -> asyncpg.Record | None:
    async with pool.acquire() as conn:
        async with conn.transaction():
            return await conn.fetchrow(
                """WITH latest_observation AS (
                       SELECT DISTINCT ON (o.mint)
                              o.account_id,o.mint,o.observation_id,o.action,o.observed_at_ms
                       FROM paper_strategy_observations o
                       WHERE o.account_id=$1
                       ORDER BY o.mint,o.observed_at_ms DESC,o.created_at DESC,o.observation_id DESC
                   ),
                   latest_entry AS (
                       SELECT d.decision_id,d.account_id,d.mint,d.action,d.created_at,d.evidence,
                              o.observed_at_ms
                       FROM latest_observation o
                       JOIN paper_decisions d
                         ON d.account_id=o.account_id AND d.mint=o.mint
                        AND d.evidence->>'candidate_observation_id'=o.observation_id
                        AND d.action=o.action
                       JOIN paper_accounts a ON a.account_id=d.account_id
                       WHERE a.paused=FALSE AND a.entries_frozen=FALSE
                         AND o.action IN ('EnterPaper','EnterPaperResearch')
                   ),
                   next_job AS (
                       SELECT j.job_id
                       FROM paper_localnet_worker_jobs j
                       JOIN latest_entry d ON d.decision_id=j.decision_id
                       WHERE j.status='queued' AND j.account_id=$1
                         AND d.created_at >= now()-interval '120 seconds'
                         AND d.created_at <= now()
                         AND to_timestamp(d.observed_at_ms / 1000.0) >= now()-interval '120 seconds'
                         AND to_timestamp(d.observed_at_ms / 1000.0) <= now()
                         AND jsonb_typeof(d.evidence)='object'
                         AND d.evidence->'execution_route'->>'venue'='pumpswap'
                         AND d.evidence->'execution_route'->>'verified'='true'
                         AND d.evidence->'strategy_route'->>'venue'='pumpswap'
                         AND d.evidence->'strategy_route'->>'verified'='true'
                       ORDER BY j.created_at,j.job_id
                       FOR UPDATE OF j SKIP LOCKED
                       LIMIT 1
                   )
                   UPDATE paper_localnet_worker_jobs j
                   SET status='running',attempt_count=1,
                       started_at=now(),updated_at=now()
                   FROM next_job
                   WHERE j.job_id=next_job.job_id
                   RETURNING j.job_id,j.decision_id,j.account_id,j.mint,j.round_trip_id""",
                account_id,
            )


async def _finish(
    pool: asyncpg.Pool, job_id: UUID, *, succeeded: bool,
    result: dict | None = None, error: str | None = None,
) -> None:
    async with pool.acquire() as conn:
        await conn.execute(
            """UPDATE paper_localnet_worker_jobs
               SET status=$2,result=$3::jsonb,last_error=$4,
                   completed_at=now(),updated_at=now()
               WHERE job_id=$1 AND status='running'""",
            job_id, "succeeded" if succeeded else "failed",
            json.dumps(result, sort_keys=True) if result is not None else None,
            error[:500] if error else None,
        )


async def _run_job(pool: asyncpg.Pool, job: asyncpg.Record) -> None:
    command = [
        sys.executable, "-m", "collector.local_p0_roundtrip",
        "--auto-manifest", "--mint", job["mint"],
        "--paper-account-id", str(job["account_id"]),
        "--decision-id", str(job["decision_id"]),
        "--round-trip-id", job["round_trip_id"],
    ]
    try:
        process = await asyncio.create_subprocess_exec(
            *command,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=420)
        except asyncio.TimeoutError:
            # The runner may have broadcast one or both localnet legs. Kill it,
            # mark the attempt terminal, and require journal-based manual recovery.
            process.kill()
            await process.communicate()
            await _finish(
                pool, job["job_id"], succeeded=False,
                error="localnet_runner_timeout_after_420_seconds_no_automatic_retry",
            )
            return
    except Exception as error:
        await _finish(
            pool, job["job_id"], succeeded=False,
            error=f"localnet_runner_start_or_wait_failed:{type(error).__name__}",
        )
        return
    stdout_text = stdout.decode("utf-8", errors="replace")[-8000:]
    if process.returncode != 0:
        # Do not persist raw process output: provider URLs may contain API keys.
        # A failed or ambiguous attempt is terminal; never auto-rebroadcast it.
        await _finish(
            pool, job["job_id"], succeeded=False,
            error=f"localnet_runner_exit_{process.returncode}:stdout_bytes={len(stdout)}:stderr_bytes={len(stderr)}",
        )
        return
    try:
        result = json.loads(stdout_text.strip().splitlines()[-1])
    except (json.JSONDecodeError, IndexError):
        await _finish(
            pool, job["job_id"], succeeded=False,
            error="localnet_runner_success_without_valid_result_json",
        )
        return
    if (
        result.get("status") != "P0_LOCALNET_LEDGER_ACCEPTED"
        or result.get("round_trip_id") != job["round_trip_id"]
        or result.get("account_id") != str(job["account_id"])
        or result.get("mint") != job["mint"]
        or result.get("cluster") != "localnet"
        or result.get("broadcast_target") != "127.0.0.1"
    ):
        await _finish(
            pool, job["job_id"], succeeded=False,
            error="localnet_runner_result_identity_or_cluster_mismatch",
            result=result,
        )
        return
    await _finish(pool, job["job_id"], succeeded=True, result=result)


async def main() -> None:
    if os.environ.get("PAPER_LOCALNET_WORKER_ENABLED", "false").strip().lower() != "true":
        print("paper_localnet_worker_disabled", flush=True)
        return
    # The venue mismatch that blocked this worker is resolved upstream: the
    # daemon now binds entry decisions to the PumpSwap route (PR #349) and
    # assesses entry economics on the candidate's PumpSwap quote, setting
    # verified=true only when route identity and the PumpSwap assessment pass
    # (PR #360). The worker still fails closed below: _enqueue_latest_authorized
    # and _claim_one only queue/claim decisions whose evidence carries
    # execution_route and strategy_route both venue='pumpswap' and
    # verified='true', and _run_job still verifies the runner's localnet
    # identity and cluster before accepting any result.
    database_url = os.environ.get("DATABASE_URL", "").strip()
    if not database_url:
        raise RuntimeError("DATABASE_URL_required")
    account_id = _required_account_id()
    try:
        poll_seconds = int(os.environ.get("PAPER_LOCALNET_WORKER_POLL_SECONDS", "10"))
    except ValueError:
        raise RuntimeError("PAPER_LOCALNET_WORKER_POLL_SECONDS_invalid") from None
    if not 5 <= poll_seconds <= 120:
        raise RuntimeError("PAPER_LOCALNET_WORKER_POLL_SECONDS_must_be_5_to_120")

    pool = await asyncpg.create_pool(database_url, min_size=1, max_size=3, command_timeout=30)
    try:
        async with pool.acquire() as conn:
            exists = await conn.fetchval(
                "SELECT EXISTS(SELECT 1 FROM paper_accounts WHERE account_id=$1)",
                account_id,
            )
        if not exists:
            raise RuntimeError("PAPER_ACCOUNT_ID_not_found_in_PAPER_database")
        print("paper_localnet_worker_ready cluster=localnet_only", flush=True)
        while True:
            try:
                await _enqueue_latest_authorized(pool, account_id)
                job = await _claim_one(pool, account_id)
                if job is not None:
                    print(
                        "paper_localnet_worker_job_started "
                        f"job_id={job['job_id']} mint={job['mint']} "
                        f"decision_id={job['decision_id']}",
                        flush=True,
                    )
                    await _run_job(pool, job)
            except Exception as error:
                # The worker remains alive, but does not bypass a failed DB or
                # execution gate. A claimed job is never silently reset to queued.
                print(
                    "paper_localnet_worker_cycle_degraded "
                    f"error_class={type(error).__name__}",
                    file=sys.stderr, flush=True,
                )
            await asyncio.sleep(poll_seconds)
    finally:
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
