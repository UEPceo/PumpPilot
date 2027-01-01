"""Opt-in worker for explicitly authorized, isolated localnet PAPER intents.

A queued intent is not a PAPER fill or position. The runner only broadcasts to
its loopback solana-test-validator; finalized evidence is imported separately
by the Rust PAPER daemon after journal reconciliation.
"""
from __future__ import annotations

import asyncio
import json
import os
import signal
import sys
from pathlib import Path
from uuid import UUID

import asyncpg

from .database_url_guard import validated_database_url


def _intent_ledger_path(intent_id: UUID, root_value: str | None = None) -> str:
    """Give each intent a fresh validator ledger; never reuse an old pool snapshot."""
    root_text = (root_value if root_value is not None
                 else os.environ.get("PAPER_LOCALNET_LEDGER_ROOT", "/data/localnet/intents")).strip()
    root = Path(root_text)
    if not root.is_absolute() or root == Path("/") or ".." in root.parts:
        raise ValueError("paper_localnet_ledger_root_must_be_safe_absolute_path")
    if not isinstance(intent_id, UUID):
        raise ValueError("paper_localnet_intent_id_invalid")
    return str(root / intent_id.hex)


def _required_account_id() -> UUID:
    try:
        return UUID(os.environ.get("PAPER_ACCOUNT_ID", ""))
    except (ValueError, TypeError):
        raise RuntimeError("PAPER_ACCOUNT_ID_must_be_an_existing_UUID") from None


# Batch 56: the local validator's fork clock on the production worker
# path. At the Agave default of 64 ticks/slot a transaction needs
# ~13-28 s of wall time to finalize on this host, beyond both the
# backend's 5 s confirmation budget (20 polls x 0.25 s) and the sealed
# 3 s simulation-to-finalized evidence window, so no production-path
# round trip could ever seal (measured 2026-12-27 on the pre-batch
# image: airdrop finalization 28.5 s; the buy leg died with
# local_validator_confirmation_timeout). Four ticks/slot (~25 ms
# slots) is the value the batch-54 lab validated end to end (12/12
# real curve round trips plus the synthetic 1% transfer-fee mint,
# exact fee reconciliation on both legs) and the batch-56 lab
# re-validates through this worker's own runner chain. The tick rate
# changes only wall-clock slot duration: account state, the transfer
# fee schedule (selected by the validator's own epoch, a slot count,
# read from the same validator that executes) and every evidence
# check are tick-independent.
LOCALNET_TICKS_PER_SLOT_DEFAULT = 4


def _localnet_ticks_per_slot() -> int:
    raw = os.environ.get("PAPER_LOCALNET_TICKS_PER_SLOT", "").strip()
    if not raw:
        return LOCALNET_TICKS_PER_SLOT_DEFAULT
    try:
        value = int(raw)
    except ValueError:
        raise RuntimeError("PAPER_LOCALNET_TICKS_PER_SLOT_invalid") from None
    if not 1 <= value <= 64:
        raise RuntimeError("PAPER_LOCALNET_TICKS_PER_SLOT_must_be_1_to_64")
    return value


async def _expire_stale(pool: asyncpg.Pool, account_id: UUID) -> int:
    async with pool.acquire() as conn:
        result = await conn.execute(
            """UPDATE paper_localnet_candidate_intents i
               SET status=CASE WHEN i.status='claimed' THEN 'failed' ELSE 'expired' END,
                   completed_at=now(),updated_at=now(),
                   last_error=CASE WHEN i.status='claimed'
                     THEN 'claimed_intent_worker_lost_manual_journal_reconciliation_required'
                     ELSE 'intent_stale_superseded_or_account_unavailable' END
               WHERE i.account_id=$1 AND (
                 (i.status='claimed' AND i.claimed_at < now()-interval '10 minutes')
                 OR
                 (i.status='queued' AND (
                      i.created_at < now()-interval '120 seconds'
                      OR i.created_at > now()
                      OR i.route_observed_at_ms < (EXTRACT(EPOCH FROM (now()-interval '120 seconds'))*1000)::BIGINT
                      OR i.route_observed_at_ms > (EXTRACT(EPOCH FROM now())*1000)::BIGINT
                      OR NOT EXISTS (
                        SELECT 1 FROM paper_accounts a
                        WHERE a.account_id=i.account_id
                          AND a.paused=FALSE AND a.entries_frozen=FALSE
                      )
                      OR NOT EXISTS (
                        SELECT 1 FROM paper_strategy_observations o
                        WHERE o.account_id=i.account_id AND o.observation_id=i.observation_id
                          AND o.mint=i.mint AND o.action=i.strategy_action
                          AND o.action IN ('EnterPaper','EnterPaperResearch')
                          AND o.observed_at_ms <= (EXTRACT(EPOCH FROM now())*1000)::BIGINT
                          AND o.observed_at_ms >= (EXTRACT(EPOCH FROM (now()-interval '120 seconds'))*1000)::BIGINT
                          AND NOT EXISTS (
                            SELECT 1 FROM paper_strategy_observations newer
                            WHERE newer.account_id=o.account_id AND newer.mint=o.mint
                              -- Batch 28: a newer Enter confirms the
                              -- verdict; only Watch/Reject supersede.
                              AND newer.action NOT IN ('EnterPaper','EnterPaperResearch')
                              AND (newer.observed_at_ms,newer.created_at,newer.observation_id)
                                  > (o.observed_at_ms,o.created_at,o.observation_id)
                          )
                      )))
               )""",
            account_id,
        )
    return int(result.rsplit(" ", 1)[-1])


async def _claim_one(pool: asyncpg.Pool, account_id: UUID) -> asyncpg.Record | None:
    async with pool.acquire() as conn:
        async with conn.transaction():
            return await conn.fetchrow(
                """WITH next_intent AS (
                       SELECT i.intent_id
                       FROM paper_localnet_candidate_intents i
                       JOIN paper_accounts a ON a.account_id=i.account_id
                       JOIN paper_strategy_observations o
                         ON o.account_id=i.account_id AND o.observation_id=i.observation_id
                        AND o.mint=i.mint AND o.action=i.strategy_action
                       WHERE i.status='queued' AND i.attempt_count=0
                         AND i.account_id=$1
                         AND a.paused=FALSE AND a.entries_frozen=FALSE
                         AND i.strategy_action IN ('EnterPaper','EnterPaperResearch')
                         AND i.created_at >= now()-interval '120 seconds'
                         AND i.created_at <= now()
                         AND i.route_observed_at_ms BETWEEN
                             (EXTRACT(EPOCH FROM (now()-interval '120 seconds'))*1000)::BIGINT
                             AND (EXTRACT(EPOCH FROM now())*1000)::BIGINT
                         AND o.observed_at_ms BETWEEN
                             (EXTRACT(EPOCH FROM (now()-interval '120 seconds'))*1000)::BIGINT
                             AND (EXTRACT(EPOCH FROM now())*1000)::BIGINT
                         AND NOT EXISTS (
                           SELECT 1 FROM paper_strategy_observations newer
                           WHERE newer.account_id=o.account_id AND newer.mint=o.mint
                             AND newer.action NOT IN ('EnterPaper','EnterPaperResearch')
                             AND (newer.observed_at_ms,newer.created_at,newer.observation_id)
                                 > (o.observed_at_ms,o.created_at,o.observation_id)
                         )
                       ORDER BY i.created_at,i.intent_id
                       FOR UPDATE OF i SKIP LOCKED LIMIT 1
                   )
                   UPDATE paper_localnet_candidate_intents i
                   SET status='claimed',attempt_count=1,claimed_at=now(),updated_at=now()
                   FROM next_intent n
                   WHERE i.intent_id=n.intent_id
                   RETURNING i.intent_id,i.account_id,i.observation_id,i.mint,
                             i.strategy_input_digest,i.strategy_input_envelope,
                             i.route_venue,i.pool_address,i.bonding_curve_address,i.route_slot,
                             i.route_observed_at_ms,i.quote_input_raw,
                             i.route_fingerprint_sha256""",
                account_id,
            )


async def _finish(
    pool: asyncpg.Pool, intent_id: UUID, *, succeeded: bool,
    result: dict | None = None, error: str | None = None,
) -> None:
    async with pool.acquire() as conn:
        await conn.execute(
            """UPDATE paper_localnet_candidate_intents
               SET status=$2,result=$3::jsonb,last_error=$4,
                   completed_at=now(),updated_at=now()
               WHERE intent_id=$1 AND status='claimed' AND attempt_count=1""",
            intent_id, "completed" if succeeded else "failed",
            json.dumps(result, sort_keys=True) if result is not None else None,
            error[:500] if error else None,
        )


async def _run_intent(pool: asyncpg.Pool, intent: asyncpg.Record) -> None:
    try:
        ledger_path = _intent_ledger_path(intent["intent_id"])
    except (KeyError, TypeError, ValueError):
        await _finish(
            pool, intent.get("intent_id") if isinstance(intent, dict) else intent["intent_id"],
            succeeded=False, error="localnet_intent_ledger_path_invalid",
        )
        return
    command = [
        sys.executable, "-m", "collector.local_p0_roundtrip",
        "--ledger", ledger_path, "--fresh",
        "--auto-manifest", "--venue", intent["route_venue"], "--mint", intent["mint"],
        "--paper-account-id", str(intent["account_id"]),
        "--intent-id", str(intent["intent_id"]),
        "--route-fingerprint", intent["route_fingerprint_sha256"],
        "--round-trip-id", f"p0-{intent['intent_id'].hex}",
        # Journaling is the worker's completion boundary. Waiting up to
        # 180 s for the daemon import blocked the serial queue and let
        # every other intent expire; the daemon imports asynchronously
        # and the journaled pair stays available until it does.
        "--execute-only",
        # Batch 56: fast fork clock (see _localnet_ticks_per_slot);
        # without it the runner's validator finalizes too slowly for
        # the sealed evidence window and every intent times out.
        "--ticks-per-slot", str(_localnet_ticks_per_slot()),
    ]
    if intent["route_venue"] == "pumpswap":
        if not intent["pool_address"] or intent["bonding_curve_address"] is not None:
            await _finish(pool, intent["intent_id"], succeeded=False,
                          error="localnet_intent_route_address_invalid")
            return
        command.extend(["--expected-pool", intent["pool_address"]])
    elif intent["route_venue"] == "pump":
        if intent["pool_address"] is not None or not intent["bonding_curve_address"]:
            await _finish(pool, intent["intent_id"], succeeded=False,
                          error="localnet_intent_route_address_invalid")
            return
        command.extend(["--expected-curve", intent["bonding_curve_address"]])
    else:
        await _finish(pool, intent["intent_id"], succeeded=False,
                      error="localnet_intent_venue_unsupported")
        return
    try:
        process = await asyncio.create_subprocess_exec(
            *command, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            start_new_session=True,
        )
        try:
            stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=420)
        except asyncio.TimeoutError:
            # The runner owns a solana-test-validator child. Kill the whole
            # isolated process group so a timed-out runner cannot orphan it.
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            await process.communicate()
            await _finish(
                pool, intent["intent_id"], succeeded=False,
                error="localnet_runner_timeout_after_420_seconds_manual_journal_reconciliation_required",
            )
            return
    except Exception as error:
        await _finish(
            pool, intent["intent_id"], succeeded=False,
            error=f"localnet_runner_start_or_wait_failed:{type(error).__name__}",
        )
        return

    stdout_text = stdout.decode("utf-8", errors="replace")[-8000:]
    if process.returncode != 0:
        await _finish(
            pool, intent["intent_id"], succeeded=False,
            error=f"localnet_runner_exit_{process.returncode}:stdout_bytes={len(stdout)}:stderr_bytes={len(stderr)}",
        )
        return
    try:
        result = json.loads(stdout_text.strip().splitlines()[-1])
    except (json.JSONDecodeError, IndexError):
        await _finish(
            pool, intent["intent_id"], succeeded=False,
            error="localnet_runner_success_without_valid_result_json",
        )
        return
    if (
        result.get("status") not in ("P0_LOCALNET_LEDGER_ACCEPTED", "P0_LOCALNET_BUY_SELL_JOURNALED")
        or result.get("intent_id") != str(intent["intent_id"])
        or result.get("account_id") != str(intent["account_id"])
        or result.get("mint") != intent["mint"]
        or result.get("venue") != intent["route_venue"]
        or result.get("pool_address") != intent["pool_address"]
        or result.get("bonding_curve_address") != intent["bonding_curve_address"]
        or result.get("route_fingerprint_sha256") != intent["route_fingerprint_sha256"]
        or result.get("cluster") != "localnet"
        or result.get("broadcast_target") != "127.0.0.1"
    ):
        await _finish(
            pool, intent["intent_id"], succeeded=False,
            error="localnet_runner_result_identity_route_or_cluster_mismatch",
            result=result,
        )
        return
    await _finish(pool, intent["intent_id"], succeeded=True, result=result)


def _heartbeat_file() -> str:
    return os.environ.get(
        "PAPER_LOCALNET_WORKER_HEARTBEAT_FILE",
        "/tmp/localnet-paper-worker-heartbeat",
    )


def _touch_heartbeat() -> None:
    """Liveness heartbeat (2027-01-01): the worker has no HTTP
    server, so the Compose healthcheck stats this file's mtime --
    the same pattern as the Rust paper runtimes. A failed touch
    degrades the log line only; it never kills the worker."""
    try:
        with open(_heartbeat_file(), "a"):
            os.utime(_heartbeat_file(), None)
    except OSError as error:
        print(
            "paper_localnet_worker_heartbeat_degraded "
            f"error_class={type(error).__name__}",
            file=sys.stderr, flush=True,
        )


async def main() -> None:
    if os.environ.get("PAPER_LOCALNET_WORKER_ENABLED", "false").strip().lower() != "true":
        print("paper_localnet_worker_disabled", flush=True)
        return
    database_url = validated_database_url(os.environ.get("DATABASE_URL", ""))
    account_id = _required_account_id()
    try:
        poll_seconds = int(os.environ.get("PAPER_LOCALNET_WORKER_POLL_SECONDS", "10"))
    except ValueError:
        raise RuntimeError("PAPER_LOCALNET_WORKER_POLL_SECONDS_invalid") from None
    if not 5 <= poll_seconds <= 120:
        raise RuntimeError("PAPER_LOCALNET_WORKER_POLL_SECONDS_must_be_5_to_120")
    # Fail fast on an invalid fork-clock override instead of after
    # the first intent has already been claimed.
    _localnet_ticks_per_slot()

    pool = await asyncpg.create_pool(database_url, min_size=1, max_size=3, command_timeout=30)
    try:
        async with pool.acquire() as conn:
            exists = await conn.fetchval(
                "SELECT EXISTS(SELECT 1 FROM paper_accounts WHERE account_id=$1)",
                account_id,
            )
            table_exists = await conn.fetchval(
                "SELECT to_regclass('paper_localnet_candidate_intents') IS NOT NULL"
            )
        if not exists:
            raise RuntimeError("PAPER_ACCOUNT_ID_not_found_in_PAPER_database")
        if not table_exists:
            raise RuntimeError("paper_localnet_candidate_intents_migration_missing")
        print("paper_localnet_worker_ready cluster=localnet_only queue=candidate_intents", flush=True)
        _touch_heartbeat()
        once = os.environ.get("PAPER_LOCALNET_WORKER_ONCE", "false").strip().lower() == "true"
        while True:
            try:
                await _expire_stale(pool, account_id)
                intent = await _claim_one(pool, account_id)
                if intent is not None:
                    print(
                        "paper_localnet_worker_intent_claimed "
                        f"intent_id={intent['intent_id']} mint={intent['mint']} "
                        f"venue={intent['route_venue']} "
                        f"route={intent['pool_address'] or intent['bonding_curve_address']}",
                        flush=True,
                    )
                    await _run_intent(pool, intent)
            except Exception as error:
                print(
                    "paper_localnet_worker_cycle_degraded "
                    f"error_class={type(error).__name__}",
                    file=sys.stderr, flush=True,
                )
            # The loop turned (work done or degraded cycle): the
            # process is alive and polling, which is exactly what
            # the healthcheck attests. A hung loop stops touching.
            _touch_heartbeat()
            if once:
                break
            await asyncio.sleep(poll_seconds)
    finally:
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
