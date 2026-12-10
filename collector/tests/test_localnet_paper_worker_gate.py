import asyncio
import os
import unittest
from unittest.mock import AsyncMock, patch

from collector.localnet_paper_worker import main


class LocalnetPaperWorkerVenueGateTests(unittest.TestCase):
    def test_opt_in_worker_no_longer_raises_jupiter_block(self):
        """The Jupiter round-trip block is gone: with the venue aligned
        upstream (route-binding PR #349, PumpSwap entry economics PR #360),
        main() proceeds past startup to pool creation. A failing pool
        creation must surface instead of the removed block, and the worker
        must not poll or execute without a database. The venue gate itself
        moved to the enqueue/claim predicates (verified='true' PumpSwap
        route-binding on both routes), covered in
        test_localnet_paper_worker.py.
        """
        env = {
            "PAPER_LOCALNET_WORKER_ENABLED": "true",
            "DATABASE_URL": "postgresql://unused@127.0.0.1:5432/unused",
            "PAPER_ACCOUNT_ID": "00000000-0000-0000-0000-000000000001",
        }
        with patch.dict(os.environ, env, clear=False), patch(
            "collector.localnet_paper_worker.asyncpg.create_pool",
            new=AsyncMock(side_effect=RuntimeError("pool_creation_failed_for_test")),
        ):
            with self.assertRaisesRegex(RuntimeError, "pool_creation_failed_for_test"):
                asyncio.run(main())

    def test_disabled_worker_exits_without_database_or_execution(self):
        with patch.dict(os.environ, {"PAPER_LOCALNET_WORKER_ENABLED": "false"}, clear=False):
            asyncio.run(main())


if __name__ == "__main__":
    unittest.main()
