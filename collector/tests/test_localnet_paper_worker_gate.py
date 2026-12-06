import asyncio
import os
import unittest
from unittest.mock import patch

from collector.localnet_paper_worker import main


class LocalnetPaperWorkerVenueGateTests(unittest.TestCase):
    def test_opt_in_worker_still_fails_closed_until_jupiter_executor_exists(self):
        env = {
            "PAPER_LOCALNET_WORKER_ENABLED": "true",
            "DATABASE_URL": "postgresql://unused",
            "PAPER_ACCOUNT_ID": "00000000-0000-0000-0000-000000000001",
        }
        with patch.dict(os.environ, env, clear=False):
            with self.assertRaisesRegex(
                RuntimeError,
                "paper_localnet_worker_blocked_jupiter_roundtrip_executor_not_implemented",
            ):
                asyncio.run(main())

    def test_disabled_worker_exits_without_database_or_execution(self):
        with patch.dict(os.environ, {"PAPER_LOCALNET_WORKER_ENABLED": "false"}, clear=False):
            asyncio.run(main())


if __name__ == "__main__":
    unittest.main()
