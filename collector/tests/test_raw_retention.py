import asyncio
import io
import json
import os
import unittest
from contextlib import redirect_stdout
from unittest.mock import AsyncMock, patch

from collector.raw_retention import (
    DEFAULT_EXPIRED_RETENTION_HOURS,
    DEFAULT_FAILED_RETENTION_HOURS,
    DEFAULT_PENDING_EXPIRY_BATCH_SIZE,
    DEFAULT_PENDING_EXPIRY_HOURS,
    QUERY_TIMEOUT_SECONDS,
    RetentionQueryError,
    count_old_backlog,
    delete_expired_terminal_notifications,
    expire_stale_pending_notifications,
    main,
    parse_args,
    pending_expiry_settings_from_env,
    pending_expiry_status_list,
    retention_cycle,
    retention_loop,
    retention_policy_from_env,
    retention_settings_from_env,
    run_retention_once,
    terminal_status_list,
)


class FakeTransaction:
    async def __aenter__(self):
        return None

    async def __aexit__(self, *args):
        return False


class FakeConnection:
    def __init__(self):
        self.calls = []
        self.timeouts = []
        self.rows = []
        self.scalar = 0

    def transaction(self):
        return FakeTransaction()

    async def fetch(self, sql, *args, timeout=None):
        self.calls.append((sql, args))
        self.timeouts.append(timeout)
        return list(self.rows)

    async def fetchval(self, sql, *args, timeout=None):
        self.calls.append((sql, args))
        self.timeouts.append(timeout)
        return self.scalar


class FakeAcquire:
    def __init__(self, conn):
        self.conn = conn

    async def __aenter__(self):
        return self.conn

    async def __aexit__(self, *args):
        return False


class FakePool:
    def __init__(self, conn):
        self.conn = conn
        self.closed = False

    def acquire(self):
        return FakeAcquire(self.conn)

    async def close(self):
        self.closed = True


class RetentionSettingsTests(unittest.TestCase):
    def test_defaults(self):
        seconds, batch = retention_settings_from_env({})
        self.assertEqual((seconds, batch), (48 * 3600, 1000))
        expiry_seconds, expiry_batch = pending_expiry_settings_from_env({})
        self.assertEqual(
            (expiry_seconds, expiry_batch),
            (DEFAULT_PENDING_EXPIRY_HOURS * 3600, DEFAULT_PENDING_EXPIRY_BATCH_SIZE),
        )
        # 2026-12-16 disk incident: 48 h pending + 48 h expired residence and
        # 250-row single batches could not track ~4,700 rows/min of inflow.
        # 2026-12-29: default 24 h -> 6 h (the module floor); no claim
        # phase reaches pending rows older than 3,600 s and coverage-pair
        # rows are exempt from expiry while incomplete.
        self.assertEqual(DEFAULT_PENDING_EXPIRY_HOURS, 6)
        self.assertEqual(DEFAULT_PENDING_EXPIRY_BATCH_SIZE, 1000)
        policy = retention_policy_from_env({})
        self.assertEqual(
            policy.failed_retention_seconds, DEFAULT_FAILED_RETENTION_HOURS * 3600,
        )
        self.assertEqual(
            policy.expired_retention_seconds, DEFAULT_EXPIRED_RETENTION_HOURS * 3600,
        )
        self.assertEqual(policy.cycle_budget_seconds, 30)

    def test_env_overrides(self):
        self.assertEqual(
            pending_expiry_settings_from_env({
                "COLLECTOR_PENDING_EXPIRY_HOURS": "72",
                "COLLECTOR_PENDING_EXPIRY_BATCH": "100",
            }),
            (72 * 3600, 100),
        )

    def test_invalid_values_fail_closed(self):
        for env in (
            {"COLLECTOR_PENDING_EXPIRY_HOURS": "not-a-number"},
            {"COLLECTOR_PENDING_EXPIRY_HOURS": "5"},
            {"COLLECTOR_PENDING_EXPIRY_HOURS": "337"},
            {"COLLECTOR_PENDING_EXPIRY_BATCH": "0"},
            {"COLLECTOR_PENDING_EXPIRY_BATCH": "5001"},
        ):
            with self.assertRaises(RuntimeError, msg=str(env)):
                pending_expiry_settings_from_env(env)

    def test_policy_invalid_values_fail_closed(self):
        for env in (
            # Failed evidence keeps a 48 h floor; it is bounded, not erasable.
            {"COLLECTOR_FAILED_RETENTION_HOURS": "47"},
            {"COLLECTOR_FAILED_RETENTION_HOURS": "337"},
            {"COLLECTOR_EXPIRED_RETENTION_HOURS": "0"},
            {"COLLECTOR_RAW_RETENTION_CYCLE_BUDGET_SECONDS": "4"},
            {"COLLECTOR_RAW_RETENTION_CYCLE_BUDGET_SECONDS": "301"},
            {"COLLECTOR_RAW_RETENTION_CYCLE_BUDGET_SECONDS": "soon"},
        ):
            with self.assertRaises(RuntimeError, msg=str(env)):
                retention_policy_from_env(env)


class ExpireStalePendingTests(unittest.IsolatedAsyncioTestCase):
    async def test_expire_marks_only_retryable_statuses_older_than_cutoff(self):
        conn = FakeConnection()
        conn.rows = [{"id": 1}, {"id": 2}]
        expired = await expire_stale_pending_notifications(
            FakePool(conn), expiry_seconds=24 * 3600, batch_size=5000,
        )
        # Three bounded statements per retryable status: lock the
        # candidate ids, filter coverage-pair rows out, apply by id.
        self.assertEqual(expired, 4)
        self.assertEqual(len(conn.calls), 6)
        candidate_calls = [conn.calls[0], conn.calls[3]]
        statuses = [args[0] for _sql, args in candidate_calls]
        self.assertEqual(statuses, ["pending", "transaction_unavailable"])
        sql, args = conn.calls[0]
        self.assertEqual(args[1], 24 * 3600)
        # The candidate window is wider than the batch (filter headroom).
        self.assertEqual(args[2], 5000 * 4)
        self.assertIn("FOR UPDATE SKIP LOCKED", sql)
        # The apply statement carries the terminal marking.
        sql, args = conn.calls[2]
        self.assertEqual(args[0], [1, 2])
        self.assertEqual(args[1], "pending")
        self.assertEqual(args[2], "expired")
        self.assertEqual(args[3], "pending_expired")
        self.assertIn("retry_exhausted = TRUE", sql)
        self.assertIn("decode_status = $3", sql)
        # Expiry is terminal: payload/transaction prune to the audit stub.
        self.assertIn("'_pruned'", sql)
        self.assertIn("raw_transaction = NULL", sql)
        # Decoded, terminal and decode-error rows are never a source here.
        for call_sql, _args in conn.calls:
            for forbidden in ("'decoded'", "'no_matching_instruction'",
                              "'failed_transaction'", "'decode_error'"):
                self.assertNotIn(forbidden, call_sql)

    async def test_expire_includes_attempts_exhausted_rows_and_keeps_their_reason(self):
        # Rows whose attempts are exhausted keep decode_status 'pending'
        # while the retry claim never reclaims them; excluding exhausted
        # rows from expiry leaked them forever.
        conn = FakeConnection()
        conn.rows = [{"id": 9}]
        expired = await expire_stale_pending_notifications(
            FakePool(conn), expiry_seconds=24 * 3600, batch_size=5000,
        )
        self.assertEqual(expired, 2)
        for sql, _args in conn.calls:
            self.assertNotIn("retry_exhausted = FALSE", sql)
        sql, _args = conn.calls[2]
        self.assertIn("WHEN raw.retry_exhausted THEN raw.retry_exhaustion_reason", sql)
        self.assertIn("ELSE $4 END", sql)

    async def test_expire_exempts_incomplete_coverage_pair_rows(self):
        # The coverage-pair claim is age-exempt: expiring a row whose
        # (signature, program_id) is referenced by an incomplete coverage
        # slot would make that slot's launch coverage uncompletable.
        # The exemption is the middle (filter) statement of the batch:
        # it drops candidate ids before the apply step touches them.
        conn = FakeConnection()
        conn.rows = [{"id": 3}]
        await expire_stale_pending_notifications(
            FakePool(conn), expiry_seconds=6 * 3600, batch_size=100,
        )
        self.assertEqual(len(conn.calls), 6)
        for sql, _args in (conn.calls[1], conn.calls[4]):
            self.assertIn("collector_mint_slot_pairs", sql)
            self.assertIn("collector_mint_slot_coverage", sql)
            self.assertIn("cov.complete = FALSE", sql)
            self.assertIn("pair.signature = cand.signature", sql)
            self.assertIn("pair.program_id = cand.program_id", sql)
            self.assertIn("NOT EXISTS", sql)
            self.assertIn("cand.id = ANY($1::bigint[])", sql)

    async def test_expire_rejects_too_short_age(self):
        conn = FakeConnection()
        with self.assertRaises(RuntimeError):
            await expire_stale_pending_notifications(
                FakePool(conn), expiry_seconds=5 * 3600, batch_size=100,
            )
        self.assertEqual(conn.calls, [])

    async def test_terminal_delete_covers_every_terminal_status(self):
        self.assertIn("expired", terminal_status_list())
        self.assertEqual(
            pending_expiry_status_list(),
            ["pending", "transaction_unavailable"],
        )
        conn = FakeConnection()
        conn.rows = [{"id": 7}]
        deleted = await delete_expired_terminal_notifications(
            FakePool(conn), retention_seconds=48 * 3600, batch_size=2000,
        )
        # decoded + no_matching_instruction + failed_transaction + expired.
        self.assertEqual(deleted, 4)
        statuses = [args[0] for _sql, args in conn.calls]
        self.assertEqual(
            statuses,
            ["decoded", "no_matching_instruction", "failed_transaction", "expired"],
        )
        for sql, _args in conn.calls:
            self.assertIn("DELETE FROM collector_raw_notifications", sql)
            self.assertIn("FOR UPDATE SKIP LOCKED", sql)
            self.assertNotIn("'decode_error'", sql)
        # Expired rows age from expiry time; the rest from receipt.
        self.assertIn("last_decode_attempt_at < now()", conn.calls[3][0])
        self.assertIn("received_at < now()", conn.calls[0][0])

    async def test_terminal_delete_rejects_failed_window_below_floor(self):
        conn = FakeConnection()
        with self.assertRaises(RuntimeError):
            await delete_expired_terminal_notifications(
                FakePool(conn), retention_seconds=48 * 3600, batch_size=100,
                failed_retention_seconds=47 * 3600,
            )
        self.assertEqual(conn.calls, [])


class RetentionCycleTests(unittest.IsolatedAsyncioTestCase):
    async def test_cycle_repeats_batches_until_caught_up(self):
        policy = retention_policy_from_env({
            "COLLECTOR_PENDING_EXPIRY_BATCH": "2",
            "COLLECTOR_RAW_RETENTION_BATCH": "2",
        })
        conn = FakeConnection()
        # Every batch returns a full batch twice, then drains.
        rounds = {"n": 0}
        real_fetch = conn.fetch

        async def draining_fetch(sql, *args, timeout=None):
            # Terminal statements (expire apply + delete) define a
            # round: 6 per round (2 expire + 4 delete), full for 2
            # rounds. Candidate/filter statements mirror the round.
            if "UPDATE collector_raw_notifications" in sql or (
                "DELETE FROM collector_raw_notifications" in sql
            ):
                rounds["n"] += 1
                if rounds["n"] <= 12:
                    return [{"id": 1}, {"id": 2}]
                return []
            return [{"id": 1}, {"id": 2}] if rounds["n"] < 12 else []

        conn.fetch = draining_fetch
        result = await retention_cycle(FakePool(conn), policy)
        self.assertEqual(result["rounds"], 3)
        self.assertFalse(result["behind"])
        self.assertEqual(result["expired"], 8)
        self.assertEqual(result["deleted"], 16)
        self.assertIsNotNone(real_fetch)

    async def test_cycle_stops_at_time_budget_and_reports_behind(self):
        policy = retention_policy_from_env({
            "COLLECTOR_PENDING_EXPIRY_BATCH": "1",
            "COLLECTOR_RAW_RETENTION_BATCH": "1",
            "COLLECTOR_RAW_RETENTION_CYCLE_BUDGET_SECONDS": "5",
        })
        conn = FakeConnection()
        conn.rows = [{"id": 1}]  # always a full batch: never caught up
        # started, round start, budget check, pause calc, budget check,
        # then the next round starts past the budget.
        ticks = iter([0.0, 0.0, 0.0, 0.0, 0.0, 100.0])
        pauses = []

        async def fake_sleep(seconds):
            pauses.append(seconds)

        result = await retention_cycle(
            FakePool(conn), policy, clock=lambda: next(ticks, 100.0),
            sleep=fake_sleep,
        )
        self.assertTrue(result["behind"])
        self.assertEqual(result["rounds"], 2)

    async def test_cycle_pauses_between_rounds_at_round_duration(self):
        # IO pacing: a round that took 4 s of disk time is followed by a
        # 4 s pause, capping retention near 50% duty cycle so evidence
        # reads keep half the disk (2026-12-16 IO incident).
        policy = retention_policy_from_env({
            "COLLECTOR_PENDING_EXPIRY_BATCH": "1",
            "COLLECTOR_RAW_RETENTION_BATCH": "1",
            "COLLECTOR_RAW_RETENTION_CYCLE_BUDGET_SECONDS": "30",
        })
        conn = FakeConnection()
        conn.rows = [{"id": 1}]  # always saturated
        ticks = iter([0.0, 0.0, 4.0, 4.0, 4.0, 4.0, 100.0])
        pauses = []

        async def fake_sleep(seconds):
            pauses.append(seconds)

        result = await retention_cycle(
            FakePool(conn), policy, clock=lambda: next(ticks, 100.0),
            sleep=fake_sleep,
        )
        self.assertTrue(result["behind"])
        self.assertEqual(pauses, [4.0])

    async def test_backlog_probe_counts_are_capped(self):
        policy = retention_policy_from_env({})
        conn = FakeConnection()
        conn.scalar = 1_001
        backlog = await count_old_backlog(FakePool(conn), policy)
        self.assertEqual(
            backlog,
            {
                "old_pending": 1_001, "old_terminal": 1_001,
                "old_expired": 1_001, "old_decode_error": 1_001,
            },
        )
        # The first status of each probe already hits the cap, so probing
        # stops there: one query per probe, each capped at cap + 1.
        self.assertEqual(len(conn.calls), 4)
        for sql, args in conn.calls:
            self.assertIn("LIMIT $3", sql)
            self.assertEqual(args[-1], 1_001)

    async def test_backlog_probe_sums_per_status_under_global_cap(self):
        # 2026-12-16 VPS: the ANY(...) probe shape scanned the received-at
        # index filtering status and timed out past 60 s per cycle. Probes
        # must run per status with an equality predicate so the
        # (decode_status, received_at) index serves each one, summing
        # under the same global cap with a shrinking LIMIT.
        policy = retention_policy_from_env({
            "COLLECTOR_PENDING_EXPIRY_HOURS": "24",
            "COLLECTOR_RAW_RETENTION_HOURS": "72",
            "COLLECTOR_FAILED_RETENTION_HOURS": "96",
            "COLLECTOR_EXPIRED_RETENTION_HOURS": "12",
        })
        conn = FakeConnection()
        # old_pending: pending + transaction_unavailable;
        # old_terminal: decoded + no_matching_instruction + failed;
        # old_expired: expired only; old_decode_error: count only.
        scalars = iter([7, 5, 3, 4, 6, 2, 9])

        async def sequenced_fetchval(sql, *args, timeout=None):
            conn.calls.append((sql, args))
            conn.timeouts.append(timeout)
            return next(scalars)

        conn.fetchval = sequenced_fetchval
        backlog = await count_old_backlog(FakePool(conn), policy, cap=100)
        self.assertEqual(
            backlog,
            {
                "old_pending": 12, "old_terminal": 13, "old_expired": 2,
                "old_decode_error": 9,
            },
        )
        probed_statuses = [args[0] for _sql, args in conn.calls]
        self.assertEqual(
            probed_statuses,
            [
                "pending", "transaction_unavailable",
                "decoded", "no_matching_instruction", "failed_transaction",
                "expired", "decode_error",
            ],
        )
        for sql, args in conn.calls:
            self.assertIn("decode_status = $1", sql)
            self.assertNotIn("ANY", sql)
        # LIMIT shrinks by what earlier statuses already counted.
        limits = [args[-1] for _sql, args in conn.calls]
        self.assertEqual(limits, [101, 94, 101, 98, 94, 101, 101])
        # Expired rows age by expiry time, everything else by receipt.
        self.assertIn("last_decode_attempt_at <", conn.calls[5][0])
        for index, (sql, _args) in enumerate(conn.calls):
            if index != 5:
                self.assertIn("received_at <", sql)
        # Each status is counted past its own window, not the shortest
        # shared one: failed keeps 96 h even though terminal is 72 h.
        # old_decode_error uses the terminal window as reference age only.
        windows = [args[1] // 3600 for _sql, args in conn.calls]
        self.assertEqual(windows, [24, 24, 72, 72, 96, 12, 72])

    async def test_backlog_probe_stops_at_cap_across_statuses(self):
        policy = retention_policy_from_env({})
        conn = FakeConnection()
        scalars = iter([60, 60, 0, 0, 0, 0, 0])

        async def sequenced_fetchval(sql, *args, timeout=None):
            conn.calls.append((sql, args))
            conn.timeouts.append(timeout)
            return next(scalars)

        conn.fetchval = sequenced_fetchval
        backlog = await count_old_backlog(FakePool(conn), policy, cap=100)
        # 60 + 60 would exceed the cap; the second probe only asks for the
        # remaining 41 and the reported value saturates at cap + 1.
        self.assertEqual(backlog["old_pending"], 101)
        self.assertEqual(conn.calls[1][1][-1], 41)

    async def test_retention_loop_expires_before_it_deletes(self):
        conn = FakeConnection()
        conn.rows = []

        async def fake_backlog(pool, policy):
            return {
                "old_pending": 0, "old_terminal": 0, "old_expired": 0,
                "old_decode_error": 0,
            }

        with (
            patch(
                "collector.raw_retention.count_old_backlog",
                side_effect=fake_backlog,
            ),
            patch("collector.raw_retention.asyncio.sleep", new=AsyncMock(
                side_effect=asyncio.CancelledError(),
            )),
        ):
            with self.assertRaises(asyncio.CancelledError):
                await retention_loop(FakePool(conn))
        # Both expire ops run before any delete op in the cycle.
        kinds = [
            "expire" if (
                "UPDATE collector_raw_notifications" in sql
                or sql.lstrip().startswith("SELECT id FROM")
            )
            else "delete"
            for sql, _args in conn.calls
        ]
        self.assertEqual(kinds, ["expire", "expire"] + ["delete"] * 4)
        statuses = [args[0] for _sql, args in conn.calls]
        self.assertNotIn("decode_error", statuses)

    async def test_following_rounds_only_reschedule_saturated_ops(self):
        # Production shape: one pending status and the expired delete are
        # backed up while every other status is drained. Following rounds
        # must re-run only the saturated ops, not all six.
        policy = retention_policy_from_env({
            "COLLECTOR_PENDING_EXPIRY_BATCH": "2",
            "COLLECTOR_RAW_RETENTION_BATCH": "2",
        })
        conn = FakeConnection()
        attempts: dict[str, int] = {}

        async def fetch(sql, *args, timeout=None):
            conn.calls.append((sql, args))
            # Attempts are counted on each op's terminal statement
            # (expire apply / delete); candidate and filter statements
            # just hand the op its rows.
            if "UPDATE collector_raw_notifications" in sql:
                kind, status = "expire", args[1]
            elif "DELETE FROM collector_raw_notifications" in sql:
                kind, status = "delete", args[0]
            else:
                return [{"id": 1}, {"id": 2}]
            name = f"{kind}:{status}"
            attempts[name] = attempts.get(name, 0) + 1
            if name in ("expire:pending", "delete:expired"):
                # Full batch twice, then drains.
                return [{"id": 1}, {"id": 2}] if attempts[name] <= 2 else [{"id": 3}]
            return [{"id": 4}]

        conn.fetch = fetch
        result = await retention_cycle(FakePool(conn), policy)
        self.assertEqual(result["rounds"], 3)
        self.assertFalse(result["behind"])
        self.assertEqual(result["errors"], 0)
        self.assertEqual(attempts["expire:pending"], 3)
        self.assertEqual(attempts["delete:expired"], 3)
        for name in (
            "expire:transaction_unavailable", "delete:decoded",
            "delete:no_matching_instruction", "delete:failed_transaction",
        ):
            self.assertEqual(attempts[name], 1, name)
        ops = result["ops"]
        self.assertEqual(ops["expire:pending"]["rounds"], 3)
        self.assertEqual(ops["expire:pending"]["rows"], 5)
        self.assertFalse(ops["expire:pending"]["saturated"])
        self.assertEqual(ops["delete:decoded"]["rounds"], 1)
        self.assertEqual(result["expired"], 6)
        self.assertEqual(result["deleted"], 8)

    async def test_op_error_is_isolated_and_counts_as_behind(self):
        # One status timing out must not starve the others: the failed op
        # is recorded, skipped in following rounds, and the cycle reports
        # behind so the loop retries it on the behind cadence.
        policy = retention_policy_from_env({
            "COLLECTOR_PENDING_EXPIRY_BATCH": "2",
            "COLLECTOR_RAW_RETENTION_BATCH": "2",
        })
        conn = FakeConnection()
        attempts: dict[str, int] = {}

        async def fetch(sql, *args, timeout=None):
            if "UPDATE collector_raw_notifications" in sql:
                kind, status = "expire", args[1]
            elif "DELETE FROM collector_raw_notifications" in sql:
                kind, status = "delete", args[0]
            else:
                return [{"id": 1}, {"id": 2}]
            name = f"{kind}:{status}"
            attempts[name] = attempts.get(name, 0) + 1
            if name == "delete:failed_transaction":
                raise TimeoutError()
            if name == "expire:pending" and attempts[name] == 1:
                return [{"id": 1}, {"id": 2}]  # saturated: one more round
            return [{"id": 3}]

        conn.fetch = fetch
        with self.assertLogs("pumppilot.raw_retention", level="WARNING") as logs:
            result = await retention_cycle(FakePool(conn), policy)
        self.assertTrue(result["behind"])
        self.assertEqual(result["errors"], 1)
        self.assertEqual(result["rounds"], 2)
        # Following round re-ran only the saturated op; the failed op was
        # not retried inside the same cycle.
        self.assertEqual(attempts["expire:pending"], 2)
        self.assertEqual(attempts["delete:failed_transaction"], 1)
        for name in (
            "expire:transaction_unavailable", "delete:decoded",
            "delete:no_matching_instruction", "delete:expired",
        ):
            self.assertEqual(attempts[name], 1, name)
        failed = result["ops"]["delete:failed_transaction"]
        self.assertEqual(failed["errors"], 1)
        self.assertEqual(failed["last_error"], "TimeoutError")
        self.assertEqual(failed["rows"], 0)
        self.assertFalse(failed["saturated"])
        # Other ops still drained in round one.
        self.assertEqual(result["deleted"], 3)
        self.assertTrue(
            any("raw_retention_op_failed" in line
                and "operation=delete:failed_transaction" in line
                for line in logs.output),
            logs.output,
        )

    async def test_cycle_reports_per_op_work_ms(self):
        policy = retention_policy_from_env({})
        conn = FakeConnection()
        conn.rows = []
        ticks = iter(range(100))

        result = await retention_cycle(
            FakePool(conn), policy,
            work_clock=lambda: next(ticks) * 0.001,
        )
        # Each op attempt measures 1 ms with the injected work clock.
        self.assertEqual(result["work_ms"], 6.0)
        for name, entry in result["ops"].items():
            self.assertEqual(entry["work_ms"], 1.0, name)
            self.assertEqual(entry["rounds"], 1, name)
            self.assertEqual(entry["errors"], 0, name)

class RetentionQueryTimeoutTests(unittest.IsolatedAsyncioTestCase):
    """2026-12-16 production: the shared worker pool's command_timeout=10
    aborted every retention cycle under ingest/decode contention, so no
    cycle ever completed. Retention statements must carry their own
    explicit timeout, and failures must name the operation."""

    async def test_every_statement_carries_the_retention_timeout(self):
        policy = retention_policy_from_env({})
        conn = FakeConnection()
        conn.rows = []
        await retention_cycle(FakePool(conn), policy)
        await count_old_backlog(FakePool(conn), policy)
        # 2 expire + 4 delete + 7 per-status backlog probes (2 pending +
        # 3 terminal + 1 expired + 1 decode_error count), all with the
        # override.
        self.assertEqual(len(conn.timeouts), 13)
        self.assertEqual(set(conn.timeouts), {QUERY_TIMEOUT_SECONDS})
        self.assertGreater(QUERY_TIMEOUT_SECONDS, 10)

    async def test_expire_timeout_names_the_operation(self):
        conn = FakeConnection()

        async def timing_out_fetch(sql, *args, timeout=None):
            raise TimeoutError()

        conn.fetch = timing_out_fetch
        with self.assertRaises(RetentionQueryError) as caught:
            await expire_stale_pending_notifications(
                FakePool(conn), expiry_seconds=24 * 3600, batch_size=1000,
            )
        self.assertEqual(caught.exception.operation, "expire:pending")
        self.assertIsInstance(caught.exception.__cause__, TimeoutError)

    async def test_delete_timeout_names_the_status(self):
        conn = FakeConnection()
        calls = {"n": 0}

        async def fail_on_failed_status(sql, *args, timeout=None):
            calls["n"] += 1
            if args[0] == "failed_transaction":
                raise TimeoutError()
            return []

        conn.fetch = fail_on_failed_status
        with self.assertRaises(RetentionQueryError) as caught:
            await delete_expired_terminal_notifications(
                FakePool(conn), retention_seconds=48 * 3600, batch_size=1000,
            )
        self.assertEqual(
            caught.exception.operation, "delete:failed_transaction",
        )

    async def test_backlog_probe_timeout_names_the_probe(self):
        policy = retention_policy_from_env({})
        conn = FakeConnection()

        async def timing_out_fetchval(sql, *args, timeout=None):
            raise TimeoutError()

        conn.fetchval = timing_out_fetchval
        with self.assertRaises(RetentionQueryError) as caught:
            await count_old_backlog(FakePool(conn), policy)
        self.assertEqual(caught.exception.operation, "backlog:old_pending")

    async def test_loop_failure_log_names_the_operation(self):
        async def failing_cycle(pool, policy):
            error = RetentionQueryError("delete:failed_transaction")
            raise error from TimeoutError()

        with (
            patch(
                "collector.raw_retention.retention_cycle",
                side_effect=failing_cycle,
            ),
            patch("collector.raw_retention.asyncio.sleep", new=AsyncMock(
                side_effect=asyncio.CancelledError(),
            )),
            self.assertLogs("pumppilot.raw_retention", level="WARNING") as logs,
        ):
            with self.assertRaises(asyncio.CancelledError):
                await retention_loop(FakePool(FakeConnection()))
        self.assertTrue(
            any(
                "raw_retention_cycle_failed" in line
                and "operation=delete:failed_transaction" in line
                and "error=TimeoutError" in line
                for line in logs.output
            ),
            logs.output,
        )


class RetentionCliTests(unittest.IsolatedAsyncioTestCase):
    def test_parse_args_defaults_to_database_url_env(self):
        args = parse_args([])
        self.assertIsNone(args.database_url)
        args = parse_args(["--database-url", "postgresql://db/test"])
        self.assertEqual(args.database_url, "postgresql://db/test")

    def test_main_refuses_without_database_url(self):
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(main([]), 2)

    def test_main_refuses_invalid_settings(self):
        env = {"DATABASE_URL": "postgresql://db/test",
               "COLLECTOR_RAW_RETENTION_HOURS": "1"}
        with patch.dict(os.environ, env, clear=True):
            self.assertEqual(main([]), 2)

    async def test_run_retention_once_expires_then_deletes_and_closes_pool(self):
        conn = FakeConnection()
        conn.rows = [{"id": 1}]
        pool = FakePool(conn)
        with patch(
            "collector.raw_retention.asyncpg.create_pool",
            new=AsyncMock(return_value=pool),
        ) as create_pool:
            result = await run_retention_once("postgresql://db/test")
        create_pool.assert_awaited_once()
        # 2 expiry statuses + 4 delete statuses, one row each, one round.
        self.assertEqual(result, {"expired": 2, "deleted": 4})
        self.assertTrue(pool.closed)
        statements = [sql for sql, _ in conn.calls]
        self.assertTrue(any("decode_status = $3" in sql for sql in statements))
        self.assertTrue(any("DELETE FROM collector_raw_notifications" in sql
                            for sql in statements))

    def test_main_prints_counts_as_json(self):
        conn = FakeConnection()
        conn.rows = [{"id": 1}]
        pool = FakePool(conn)
        env = {"DATABASE_URL": "postgresql://db/test"}
        with (
            patch.dict(os.environ, env, clear=True),
            patch(
                "collector.raw_retention.asyncpg.create_pool",
                new=AsyncMock(return_value=pool),
            ),
            redirect_stdout(io.StringIO()) as out,
        ):
            self.assertEqual(main([]), 0)
        self.assertEqual(json.loads(out.getvalue()), {"deleted": 4, "expired": 2})


if __name__ == "__main__":
    unittest.main()
