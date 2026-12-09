import unittest
from unittest.mock import AsyncMock, patch

from collector.reconcile_provider import main, require_no_manual_hold


class FakeTransaction:
    async def __aenter__(self):
        return None

    async def __aexit__(self, *args):
        return False


class FakeConnection:
    def __init__(self, alert_types, blocked=True):
        self.alert_types = alert_types
        self.blocked = blocked
        self.executes = []
        self.closed = False

    def transaction(self):
        return FakeTransaction()

    async def fetchrow(self, sql, *args):
        return {"latest_seen_slot": 100, "last_observed_slot": 100}

    async def fetchval(self, sql, *args):
        if "integrity_blocked" in sql:
            return self.blocked
        return None

    async def fetch(self, sql, *args):
        return [{"alert_type": alert_type} for alert_type in self.alert_types]

    async def execute(self, sql, *args):
        self.executes.append((sql, args))
        return "UPDATE 1"

    async def close(self):
        self.closed = True


class ManualHoldGuardTests(unittest.TestCase):
    def test_accepts_empty_and_regression_only_alerts(self):
        require_no_manual_hold([])
        require_no_manual_hold(["provider_slot_regression"])
        require_no_manual_hold(
            ["provider_slot_regression", "provider_slot_regression"])

    def test_refuses_manual_hold_and_unknown_alert_types(self):
        for alert_types in (
            ["manual_integrity_hold"],
            ["provider_slot_regression", "manual_integrity_hold"],
            ["something_else"],
        ):
            with self.assertRaisesRegex(
                ValueError,
                "manual_or_unknown_integrity_hold_requires_separate_review",
                msg=str(alert_types),
            ):
                require_no_manual_hold(alert_types)


class ReconcileProviderMainTests(unittest.IsolatedAsyncioTestCase):
    def _argv(self):
        return [
            "reconcile_provider",
            "--provider-id", "solana-public",
            "--verified-slot", "100",
            "--evidence-reference", "ticket-1",
        ]

    async def test_manual_hold_refuses_and_changes_nothing(self):
        conn = FakeConnection(["manual_integrity_hold"])
        with (
            patch("sys.argv", self._argv()),
            patch.dict("os.environ", {"DATABASE_URL": "postgresql://db/test"},
                       clear=False),
            patch(
                "collector.reconcile_provider.asyncpg.connect",
                new=AsyncMock(return_value=conn),
            ),
        ):
            with self.assertRaisesRegex(
                SystemExit,
                "manual_or_unknown_integrity_hold_requires_separate_review",
            ):
                await main()
        self.assertEqual(conn.executes, [])
        self.assertTrue(conn.closed)

    async def test_regression_only_clears_latch_and_resolves_only_regressions(self):
        conn = FakeConnection(["provider_slot_regression"])
        with (
            patch("sys.argv", self._argv()),
            patch.dict("os.environ", {"DATABASE_URL": "postgresql://db/test"},
                       clear=False),
            patch(
                "collector.reconcile_provider.asyncpg.connect",
                new=AsyncMock(return_value=conn),
            ),
        ):
            await main()
        statements = [sql for sql, _ in conn.executes]
        self.assertTrue(any("integrity_blocked=FALSE" in sql for sql in statements))
        resolve = [sql for sql in statements
                   if "collector_integrity_alerts SET resolved_at" in sql]
        self.assertEqual(len(resolve), 1)
        self.assertIn("alert_type='provider_slot_regression'", resolve[0])
        self.assertTrue(conn.closed)


if __name__ == "__main__":
    unittest.main()
