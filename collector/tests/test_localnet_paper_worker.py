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
    def __init__(self, fetch_rows=None, fetch_row=None):
        self.fetch_rows = fetch_rows or []
        self.fetch_row = fetch_row
        self.last_query = None
        self.last_args = None
        self.executed = None

    async def fetch(self, query, *args):
        self.last_query, self.last_args = query, args
        return self.fetch_rows

    async def fetchrow(self, query, *args):
        self.last_query, self.last_args = query, args
        return self.fetch_row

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

    def acquire(self):
        return _Acquire(self.connection)


class _Process:
    def __init__(self, returncode, stdout=b"", stderr=b""):
        self.returncode = returncode
        self._stdout = stdout
        self._stderr = stderr

    async def communicate(self):
        return self._stdout, self._stderr

    def kill(self):
        self.killed = True


class _MainConnection(_Connection):
    async def fetchval(self, query, *args):
        self.last_query, self.last_args = query, args
        return True


class _MainPool(_Pool):
    def __init__(self, connection):
        super().__init__(connection)
        self.closed = False

    async def close(self):
        self.closed = True


class LocalnetPaperWorkerTests(unittest.IsolatedAsyncioTestCase):
    async def test_main_starts_polling_when_enabled(self):
        """Regression: main() must no longer raise the Jupiter round-trip block.

        With PAPER_LOCALNET_WORKER_ENABLED=true the worker reaches
        paper_localnet_worker_ready and polls; the loop is stopped by making
        asyncio.sleep raise, so the test never blocks. The fake pool returns
        no rows, so the real fail-closed enqueue/claim predicates run and
        queue nothing.
        """
        account_id = uuid4()
        connection = _MainConnection(fetch_rows=[], fetch_row=None)
        pool = _MainPool(connection)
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
        self.assertIn("paper_localnet_worker_ready", stdout.getvalue())
        self.assertTrue(pool.closed)
        # The enqueue pass ran with the verified route-binding predicates intact.
        self.assertIn("evidence->'execution_route'->>'verified'='true'", connection.last_query)

    async def test_main_still_requires_database_url_when_enabled(self):
        """Removing the startup block must not weaken the remaining guards."""
        env = {
            "PAPER_LOCALNET_WORKER_ENABLED": "true",
            "PAPER_ACCOUNT_ID": str(uuid4()),
        }
        with patch.dict(os.environ, env, clear=True):
            with self.assertRaisesRegex(RuntimeError, "DATABASE_URL is required"):
                await worker.main()

    async def test_enqueue_query_filters_only_the_latest_decision_per_mint(self):
        account_id = uuid4()
        connection = _Connection(fetch_rows=[])
        queued = await worker._enqueue_latest_authorized(_Pool(connection), account_id)
        self.assertEqual(queued, 0)
        query = connection.last_query
        self.assertIn("DISTINCT ON (o.mint)", query)
        self.assertIn("FROM paper_strategy_observations o", query)
        self.assertIn("d.evidence->>'candidate_observation_id'=o.observation_id", query)
        self.assertIn("ORDER BY o.mint,o.observed_at_ms DESC,o.created_at DESC,o.observation_id DESC", query)
        self.assertIn("a.paused=FALSE AND a.entries_frozen=FALSE", query)
        self.assertIn("o.action IN ('EnterPaper','EnterPaperResearch')", query)
        self.assertIn("jsonb_typeof(evidence)='object'", query)
        self.assertIn("evidence->'execution_route'->>'venue'='pumpswap'", query)
        self.assertIn("evidence->'execution_route'->>'verified'='true'", query)
        self.assertIn("evidence->'strategy_route'->>'venue'='pumpswap'", query)
        self.assertIn("evidence->'strategy_route'->>'verified'='true'", query)
        self.assertIn("LIMIT 5", query)
        self.assertIn("ON CONFLICT DO NOTHING", query)
        self.assertEqual(connection.last_args, (account_id,))

    async def test_claim_uses_skip_locked_and_marks_single_job(self):
        job = {"job_id": uuid4(), "decision_id": uuid4(), "account_id": uuid4(),
               "mint": "M" * 32, "round_trip_id": "p0-test"}
        connection = _Connection(fetch_row=job)
        claimed = await worker._claim_one(_Pool(connection), job["account_id"])
        self.assertEqual(claimed, job)
        self.assertIn("FOR UPDATE OF j SKIP LOCKED", connection.last_query)
        self.assertIn("j.status='queued' AND j.account_id=$1", connection.last_query)
        self.assertIn("a.paused=FALSE AND a.entries_frozen=FALSE", connection.last_query)
        self.assertIn("FROM paper_strategy_observations o", connection.last_query)
        self.assertIn("d.evidence->>'candidate_observation_id'=o.observation_id", connection.last_query)
        self.assertIn("latest_entry d ON d.decision_id=j.decision_id", connection.last_query)
        self.assertIn("evidence->'strategy_route'->>'venue'='pumpswap'", connection.last_query)
        self.assertEqual(connection.last_args, (job["account_id"],))
        self.assertIn("status='running'", connection.last_query)

    async def test_runner_is_bound_to_exact_mint_account_and_decision(self):
        job = {"job_id": uuid4(), "decision_id": uuid4(), "account_id": uuid4(),
               "mint": "M" * 32, "round_trip_id": "p0-test"}
        result = {
            "status": "P0_LOCALNET_LEDGER_ACCEPTED",
            "round_trip_id": "p0-test",
            "account_id": str(job["account_id"]),
            "mint": job["mint"],
            "cluster": "localnet",
            "broadcast_target": "127.0.0.1",
        }
        process = _Process(0, json.dumps(result).encode(), b"")
        connection = _Connection()
        with patch(
            "collector.localnet_paper_worker.asyncio.create_subprocess_exec",
            new=AsyncMock(return_value=process),
        ) as spawn:
            await worker._run_job(_Pool(connection), job)
        command = spawn.await_args.args
        self.assertIn("--mint", command)
        self.assertEqual(command[command.index("--mint") + 1], job["mint"])
        self.assertEqual(command[command.index("--paper-account-id") + 1], str(job["account_id"]))
        self.assertEqual(command[command.index("--decision-id") + 1], str(job["decision_id"]))
        self.assertIn("--auto-manifest", command)
        self.assertEqual(connection.executed[1][1], "succeeded")

    async def test_worker_rejects_success_payload_for_another_mint(self):
        job = {"job_id": uuid4(), "decision_id": uuid4(), "account_id": uuid4(),
               "mint": "M" * 32, "round_trip_id": "p0-test"}
        result = {
            "status": "P0_LOCALNET_LEDGER_ACCEPTED",
            "round_trip_id": job["round_trip_id"],
            "account_id": str(job["account_id"]),
            "mint": "N" * 32,
            "cluster": "localnet",
            "broadcast_target": "127.0.0.1",
        }
        process = _Process(0, json.dumps(result).encode(), b"")
        connection = _Connection()
        with patch(
            "collector.localnet_paper_worker.asyncio.create_subprocess_exec",
            new=AsyncMock(return_value=process),
        ):
            await worker._run_job(_Pool(connection), job)
        self.assertEqual(connection.executed[1][1], "failed")
        self.assertEqual(connection.executed[1][3], "localnet_runner_result_identity_or_cluster_mismatch")

    async def test_timed_out_runner_is_killed_and_terminal(self):
        job = {"job_id": uuid4(), "decision_id": uuid4(), "account_id": uuid4(),
               "mint": "M" * 32, "round_trip_id": "p0-test"}
        process = _Process(0, b"", b"")
        process.communicate = AsyncMock(return_value=(b"", b""))
        connection = _Connection()

        async def force_timeout(coroutine, timeout):
            coroutine.close()
            raise asyncio.TimeoutError()

        with patch(
            "collector.localnet_paper_worker.asyncio.create_subprocess_exec",
            new=AsyncMock(return_value=process),
        ), patch(
            "collector.localnet_paper_worker.asyncio.wait_for",
            new=force_timeout,
        ):
            await worker._run_job(_Pool(connection), job)
        self.assertTrue(process.killed)
        self.assertEqual(connection.executed[1][1], "failed")
        self.assertIn("timeout_after_420_seconds", connection.executed[1][3])

    async def test_failed_runner_is_terminal_and_not_retried(self):
        job = {"job_id": uuid4(), "decision_id": uuid4(), "account_id": uuid4(),
               "mint": "M" * 32, "round_trip_id": "p0-test"}
        process = _Process(1, b"", b"localnet failure")
        connection = _Connection()
        with patch(
            "collector.localnet_paper_worker.asyncio.create_subprocess_exec",
            new=AsyncMock(return_value=process),
        ):
            await worker._run_job(_Pool(connection), job)
        self.assertEqual(connection.executed[1][1], "failed")
        self.assertIn("localnet_runner_exit_1", connection.executed[1][3])


if __name__ == "__main__":
    unittest.main()
