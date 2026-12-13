from __future__ import annotations

import asyncio
import io
import json
import os
import unittest
from contextlib import redirect_stdout
from unittest.mock import AsyncMock, patch
from uuid import uuid4

from collector import localnet_paper_worker as worker


class _Transaction:
    async def __aenter__(self):
        return self
    async def __aexit__(self, *_args):
        return False


class _Connection:
    def __init__(self, fetch_row=None, fetchval=True):
        self.fetch_row = fetch_row
        self.fetchval_value = fetchval
        self.last_query = None
        self.last_args = None
        self.executed = None

    async def fetchrow(self, query, *args):
        self.last_query, self.last_args = query, args
        return self.fetch_row

    async def fetchval(self, query, *args):
        self.last_query, self.last_args = query, args
        return self.fetchval_value

    async def execute(self, query, *args):
        self.executed = (query, args)
        return "UPDATE 1"

    def transaction(self):
        return _Transaction()


class _Acquire:
    def __init__(self, connection):
        self.connection = connection
    async def __aenter__(self):
        return self.connection
    async def __aexit__(self, *_args):
        return False


class _Pool:
    def __init__(self, connection):
        self.connection = connection
        self.closed = False
    def acquire(self):
        return _Acquire(self.connection)
    async def close(self):
        self.closed = True


class _Process:
    def __init__(self, returncode, stdout=b"", stderr=b""):
        self.returncode = returncode
        self.pid = 43210
        self._stdout = stdout
        self._stderr = stderr
        self.killed = False
    async def communicate(self):
        return self._stdout, self._stderr
    def kill(self):
        self.killed = True


class LocalnetPaperIntentWorkerTests(unittest.IsolatedAsyncioTestCase):
    def _intent(self):
        return {
            "intent_id": uuid4(),
            "account_id": uuid4(),
            "observation_id": "obs-" + "a" * 32,
            "mint": "M" * 32,
            "strategy_input_digest": "a" * 64,
            "strategy_input_envelope": "{}",
            "route_venue": "pumpswap",
            "pool_address": "P" * 32,
            "bonding_curve_address": None,
            "route_slot": 123,
            "route_observed_at_ms": 1_800_000_000_000,
            "quote_input_raw": 100_000_000,
            "route_fingerprint_sha256": "b" * 64,
        }

    async def test_claim_uses_intent_queue_and_not_paper_decisions(self):
        intent = self._intent()
        connection = _Connection(fetch_row=intent)
        claimed = await worker._claim_one(_Pool(connection), intent["account_id"])
        self.assertEqual(claimed, intent)
        query = connection.last_query
        self.assertIn("paper_localnet_candidate_intents", query)
        self.assertIn("paper_strategy_observations", query)
        self.assertIn("FOR UPDATE OF i SKIP LOCKED", query)
        self.assertIn("a.paused=FALSE AND a.entries_frozen=FALSE", query)
        self.assertIn("i.attempt_count=0", query)
        self.assertIn("i.route_observed_at_ms BETWEEN", query)
        self.assertNotIn("paper_decisions", query)
        self.assertEqual(connection.last_args, (intent["account_id"],))

    async def test_expire_stale_or_superseded_intents(self):
        connection = _Connection()
        count = await worker._expire_stale(_Pool(connection), uuid4())
        self.assertEqual(count, 1)
        self.assertIn("i.status='claimed'", connection.executed[0])
        self.assertIn("i.claimed_at < now()-interval '10 minutes'", connection.executed[0])
        self.assertIn("THEN 'failed'", connection.executed[0])
        self.assertIn("ELSE 'expired'", connection.executed[0])
        self.assertIn("paper_strategy_observations", connection.executed[0])
        self.assertIn("entries_frozen=FALSE", connection.executed[0])

    async def test_run_passes_intent_and_exact_pool_to_runner(self):
        intent = self._intent()
        result = {
            "status": "P0_LOCALNET_LEDGER_ACCEPTED",
            "intent_id": str(intent["intent_id"]),
            "account_id": str(intent["account_id"]),
            "mint": intent["mint"],
            "venue": intent["route_venue"],
            "pool_address": intent["pool_address"],
            "bonding_curve_address": None,
            "route_fingerprint_sha256": intent["route_fingerprint_sha256"],
            "cluster": "localnet",
            "broadcast_target": "127.0.0.1",
        }
        process = _Process(0, json.dumps(result).encode(), b"")
        connection = _Connection()
        with patch(
            "collector.localnet_paper_worker.asyncio.create_subprocess_exec",
            new=AsyncMock(return_value=process),
        ) as spawn:
            await worker._run_intent(_Pool(connection), intent)
        command = spawn.await_args.args
        self.assertIn("--intent-id", command)
        self.assertEqual(command[command.index("--intent-id") + 1], str(intent["intent_id"]))
        self.assertIn("--fresh", command)
        self.assertEqual(
            command[command.index("--ledger") + 1],
            f"/data/localnet/intents/{intent['intent_id'].hex}",
        )
        self.assertEqual(command[command.index("--venue") + 1], "pumpswap")
        self.assertEqual(command[command.index("--expected-pool") + 1], intent["pool_address"])
        self.assertNotIn("--expected-curve", command)
        self.assertEqual(command[command.index("--route-fingerprint") + 1], intent["route_fingerprint_sha256"])
        self.assertNotIn("--decision-id", command)
        self.assertEqual(connection.executed[1][1], "completed")

    async def test_run_passes_exact_bonding_curve_to_runner(self):
        intent = self._intent()
        intent["route_venue"] = "pump"
        intent["pool_address"] = None
        intent["bonding_curve_address"] = "C" * 32
        result = {
            "status": "P0_LOCALNET_LEDGER_ACCEPTED",
            "intent_id": str(intent["intent_id"]),
            "account_id": str(intent["account_id"]),
            "mint": intent["mint"],
            "venue": "pump",
            "pool_address": None,
            "bonding_curve_address": intent["bonding_curve_address"],
            "route_fingerprint_sha256": intent["route_fingerprint_sha256"],
            "cluster": "localnet",
            "broadcast_target": "127.0.0.1",
        }
        process = _Process(0, json.dumps(result).encode(), b"")
        connection = _Connection()
        with patch(
            "collector.localnet_paper_worker.asyncio.create_subprocess_exec",
            new=AsyncMock(return_value=process),
        ) as spawn:
            await worker._run_intent(_Pool(connection), intent)
        command = spawn.await_args.args
        self.assertEqual(command[command.index("--venue") + 1], "pump")
        self.assertEqual(command[command.index("--expected-curve") + 1], intent["bonding_curve_address"])
        self.assertNotIn("--expected-pool", command)
        self.assertEqual(connection.executed[1][1], "completed")

    def test_each_intent_gets_a_unique_fresh_ledger(self):
        first = uuid4()
        second = uuid4()
        root = "/tmp/pumppilot-localnet-intents"
        self.assertEqual(
            worker._intent_ledger_path(first, root),
            f"{root}/{first.hex}",
        )
        self.assertNotEqual(
            worker._intent_ledger_path(first, root),
            worker._intent_ledger_path(second, root),
        )
        with self.assertRaisesRegex(ValueError, "safe_absolute_path"):
            worker._intent_ledger_path(first, "relative/ledger")

    async def test_worker_rejects_runner_pool_mismatch(self):
        intent = self._intent()
        result = {
            "status": "P0_LOCALNET_LEDGER_ACCEPTED",
            "intent_id": str(intent["intent_id"]),
            "account_id": str(intent["account_id"]),
            "mint": intent["mint"],
            "pool_address": "Q" * 32,
            "route_fingerprint_sha256": intent["route_fingerprint_sha256"],
            "cluster": "localnet",
            "broadcast_target": "127.0.0.1",
        }
        process = _Process(0, json.dumps(result).encode(), b"")
        connection = _Connection()
        with patch(
            "collector.localnet_paper_worker.asyncio.create_subprocess_exec",
            new=AsyncMock(return_value=process),
        ):
            await worker._run_intent(_Pool(connection), intent)
        self.assertEqual(connection.executed[1][1], "failed")
        self.assertEqual(connection.executed[1][3], "localnet_runner_result_identity_route_or_cluster_mismatch")

    async def test_timeout_is_terminal_and_does_not_retry(self):
        intent = self._intent()
        process = _Process(0)
        async def force_timeout(coroutine, timeout):
            coroutine.close()
            raise asyncio.TimeoutError()
        connection = _Connection()
        with patch(
            "collector.localnet_paper_worker.asyncio.create_subprocess_exec",
            new=AsyncMock(return_value=process),
        ), patch(
            "collector.localnet_paper_worker.asyncio.wait_for",
            new=force_timeout,
        ), patch(
            "collector.localnet_paper_worker.os.killpg",
        ) as killpg:
            await worker._run_intent(_Pool(connection), intent)
        killpg.assert_called_once_with(process.pid, worker.signal.SIGKILL)
        self.assertEqual(connection.executed[1][1], "failed")
        self.assertIn("manual_journal_reconciliation_required", connection.executed[1][3])

    async def test_failed_runner_is_terminal(self):
        intent = self._intent()
        process = _Process(1, b"", b"localnet failure")
        connection = _Connection()
        with patch(
            "collector.localnet_paper_worker.asyncio.create_subprocess_exec",
            new=AsyncMock(return_value=process),
        ):
            await worker._run_intent(_Pool(connection), intent)
        self.assertEqual(connection.executed[1][1], "failed")
        self.assertIn("localnet_runner_exit_1", connection.executed[1][3])

    async def test_main_polls_intent_queue_when_opted_in(self):
        account_id = uuid4()
        connection = _Connection(fetch_row=None, fetchval=True)
        pool = _Pool(connection)
        env = {
            "PAPER_LOCALNET_WORKER_ENABLED": "true",
            "DATABASE_URL": "postgresql://paper@localhost/paper",
            "PAPER_ACCOUNT_ID": str(account_id),
            "PAPER_LOCALNET_WORKER_POLL_SECONDS": "10",
        }
        stdout = io.StringIO()
        with patch.dict(os.environ, env, clear=False), patch(
            "collector.localnet_paper_worker.asyncpg.create_pool",
            new=AsyncMock(return_value=pool),
        ), patch(
            "collector.localnet_paper_worker.asyncio.sleep",
            new=AsyncMock(side_effect=RuntimeError("stop_polling")),
        ), redirect_stdout(stdout):
            with self.assertRaisesRegex(RuntimeError, "stop_polling"):
                await worker.main()
        self.assertIn("queue=candidate_intents", stdout.getvalue())
        self.assertTrue(pool.closed)

    async def test_main_once_claims_at_most_one_intent_and_exits_without_sleep(self):
        account_id = uuid4()
        intent = self._intent()
        connection = _Connection(fetch_row=intent, fetchval=True)
        pool = _Pool(connection)
        env = {
            "PAPER_LOCALNET_WORKER_ENABLED": "true",
            "PAPER_LOCALNET_WORKER_ONCE": "true",
            "DATABASE_URL": "postgresql://paper@localhost/paper",
            "PAPER_ACCOUNT_ID": str(account_id),
            "PAPER_LOCALNET_WORKER_POLL_SECONDS": "10",
        }
        stdout = io.StringIO()
        with patch.dict(os.environ, env, clear=False), patch(
            "collector.localnet_paper_worker.asyncpg.create_pool",
            new=AsyncMock(return_value=pool),
        ), patch(
            "collector.localnet_paper_worker._expire_stale",
            new=AsyncMock(return_value=0),
        ), patch(
            "collector.localnet_paper_worker._claim_one",
            new=AsyncMock(return_value=intent),
        ) as claim, patch(
            "collector.localnet_paper_worker._run_intent",
            new=AsyncMock(),
        ) as run_intent, patch(
            "collector.localnet_paper_worker.asyncio.sleep",
            new=AsyncMock(),
        ) as sleep, redirect_stdout(stdout):
            await worker.main()
        claim.assert_awaited_once()
        run_intent.assert_awaited_once_with(pool, intent)
        sleep.assert_not_awaited()
        self.assertIn("queue=candidate_intents", stdout.getvalue())
        self.assertTrue(pool.closed)

    async def test_main_once_exits_cleanly_when_queue_is_empty(self):
        account_id = uuid4()
        connection = _Connection(fetch_row=None, fetchval=True)
        pool = _Pool(connection)
        env = {
            "PAPER_LOCALNET_WORKER_ENABLED": "true",
            "PAPER_LOCALNET_WORKER_ONCE": "true",
            "DATABASE_URL": "postgresql://paper@localhost/paper",
            "PAPER_ACCOUNT_ID": str(account_id),
        }
        with patch.dict(os.environ, env, clear=False), patch(
            "collector.localnet_paper_worker.asyncpg.create_pool",
            new=AsyncMock(return_value=pool),
        ), patch(
            "collector.localnet_paper_worker._expire_stale",
            new=AsyncMock(return_value=0),
        ), patch(
            "collector.localnet_paper_worker._claim_one",
            new=AsyncMock(return_value=None),
        ) as claim, patch(
            "collector.localnet_paper_worker.asyncio.sleep",
            new=AsyncMock(),
        ) as sleep:
            await worker.main()
        claim.assert_awaited_once()
        sleep.assert_not_awaited()
        self.assertTrue(pool.closed)

    async def test_main_requires_migration_before_polling(self):
        class _MigrationConnection(_Connection):
            def __init__(self):
                super().__init__()
                self.values = [True, False]
            async def fetchval(self, query, *args):
                self.last_query, self.last_args = query, args
                return self.values.pop(0)
        connection = _MigrationConnection()
        pool = _Pool(connection)
        env = {
            "PAPER_LOCALNET_WORKER_ENABLED": "true",
            "DATABASE_URL": "postgresql://paper@localhost/paper",
            "PAPER_ACCOUNT_ID": str(uuid4()),
        }
        with patch.dict(os.environ, env, clear=False), patch(
            "collector.localnet_paper_worker.asyncpg.create_pool",
            new=AsyncMock(return_value=pool),
        ):
            with self.assertRaisesRegex(RuntimeError, "candidate_intents_migration_missing"):
                await worker.main()
        self.assertTrue(pool.closed)


if __name__ == "__main__":
    unittest.main()
