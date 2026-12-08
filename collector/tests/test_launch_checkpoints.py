import unittest

from collector.launch_checkpoints import (
    BATCH_LIMIT,
    CAPTURE_DUE_CHECKPOINTS_SQL,
    CHECKPOINT_OFFSETS,
    capture_due_checkpoints,
)


class _FakeConnection:
    def __init__(self, result="INSERT 0 2"):
        self.result = result
        self.calls = []

    async def execute(self, query, limit):
        self.calls.append((query, limit))
        return self.result


class _FakeAcquire:
    def __init__(self, connection):
        self.connection = connection

    async def __aenter__(self):
        return self.connection

    async def __aexit__(self, *args):
        return False


class _FakePool:
    def __init__(self, connection):
        self.connection = connection

    def acquire(self):
        return _FakeAcquire(self.connection)


class LaunchCheckpointTests(unittest.IsolatedAsyncioTestCase):
    def test_offsets_are_stable_and_ordered(self):
        self.assertEqual(CHECKPOINT_OFFSETS, (("1m", 60), ("5m", 300), ("15m", 900)))

    def test_sql_keeps_unobserved_risk_and_exit_fields_null(self):
        self.assertIn("NOT EXISTS", CAPTURE_DUE_CHECKPOINTS_SQL)
        self.assertIn("liquidity_quote, market_cap_quote", CAPTURE_DUE_CHECKPOINTS_SQL)
        self.assertIn("'size_specific_exit_quote_available', FALSE", CAPTURE_DUE_CHECKPOINTS_SQL)
        self.assertIn("THEN 'censored' ELSE 'partial'", CAPTURE_DUE_CHECKPOINTS_SQL)
        self.assertIn("ON CONFLICT (mint, checkpoint_name) DO NOTHING", CAPTURE_DUE_CHECKPOINTS_SQL)
        self.assertNotIn("execution_ready = TRUE", CAPTURE_DUE_CHECKPOINTS_SQL)

    async def test_capture_uses_bounded_batch_and_reports_insert_count(self):
        connection = _FakeConnection("INSERT 0 7")
        inserted = await capture_due_checkpoints(_FakePool(connection))
        self.assertEqual(inserted, 7)
        self.assertEqual(len(connection.calls), 1)
        self.assertEqual(connection.calls[0][0], CAPTURE_DUE_CHECKPOINTS_SQL)
        self.assertEqual(connection.calls[0][1], BATCH_LIMIT)

    async def test_capture_handles_unparseable_driver_result(self):
        connection = _FakeConnection("UPDATE 0")
        inserted = await capture_due_checkpoints(_FakePool(connection))
        self.assertEqual(inserted, 0)


if __name__ == "__main__":
    unittest.main()
