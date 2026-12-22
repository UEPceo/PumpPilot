"""Long-running migration classification and statement_timeout handling.

Regression cover for the 2026-12-16 VPS deploy failure: migration 077
validates a CHECK over collector_raw_notifications, which scans the whole
table and cannot finish inside the ordinary 30-second statement budget on
a populated install. Large-table transactional migrations must run with
the 30-minute budget, scoped so the ordinary budget returns afterwards.
"""
import unittest
from pathlib import Path

from collector.migrate import (
    CONCURRENT_DROP_INDEX_MIGRATIONS,
    CONCURRENT_INDEX_MIGRATIONS,
    apply_concurrent_drop_indexes,
    concurrent_drop_index_names,
    LONG_RUNNING_MIGRATIONS,
    LONG_STATEMENT_TIMEOUT,
    ORDINARY_STATEMENT_TIMEOUT,
    apply_transactional_migration,
    is_long_running_migration,
    statement_timeout_for,
)

MIGRATIONS_DIR = Path(__file__).resolve().parents[1] / "migrations"


class _FakeTransaction:
    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


class _FakeConnection:
    def __init__(self):
        self.executed = []

    def transaction(self):
        return _FakeTransaction()

    async def execute(self, sql, *args):
        self.executed.append((sql, args))
        return "OK"


class LongRunningClassificationTests(unittest.TestCase):
    def test_yellowstone_and_fee_recipient_migrations_are_long_running(self):
        self.assertTrue(is_long_running_migration("077_yellowstone_transaction_index.sql"))
        self.assertTrue(is_long_running_migration("078_pump_trade_event_fee_recipient.sql"))
        self.assertEqual(
            statement_timeout_for("077_yellowstone_transaction_index.sql"),
            LONG_STATEMENT_TIMEOUT,
        )
        self.assertEqual(
            statement_timeout_for("078_pump_trade_event_fee_recipient.sql"),
            LONG_STATEMENT_TIMEOUT,
        )

    def test_new_table_migrations_stay_on_ordinary_budget(self):
        for name in (
            "079_runtime_trade_event_journal.sql",
            "080_jito_tip_floor_observations.sql",
            "082_runtime_trade_event_mirror_state.sql",
        ):
            self.assertFalse(is_long_running_migration(name), name)
            self.assertEqual(statement_timeout_for(name), ORDINARY_STATEMENT_TIMEOUT)

    def test_long_running_entries_exist_and_never_overlap_concurrent(self):
        for name in LONG_RUNNING_MIGRATIONS:
            self.assertTrue((MIGRATIONS_DIR / name).is_file(), name)
        self.assertFalse(
            LONG_RUNNING_MIGRATIONS & CONCURRENT_INDEX_MIGRATIONS.keys()
        )


class ApplyTransactionalMigrationTests(unittest.IsolatedAsyncioTestCase):
    async def test_long_running_migration_raises_timeout_locally_first(self):
        conn = _FakeConnection()
        await apply_transactional_migration(
            conn, "077_yellowstone_transaction_index.sql", "ALTER TABLE t ADD c INT;"
        )
        self.assertEqual(conn.executed[0], ("SET LOCAL lock_timeout = '5s'", ()))
        self.assertEqual(
            conn.executed[1],
            (f"SET LOCAL statement_timeout = '{LONG_STATEMENT_TIMEOUT}'", ()),
        )
        self.assertEqual(conn.executed[2], ("ALTER TABLE t ADD c INT;", ()))
        self.assertEqual(
            conn.executed[3],
            (
                "INSERT INTO schema_migrations(version) VALUES($1)",
                ("077_yellowstone_transaction_index.sql",),
            ),
        )
        self.assertEqual(len(conn.executed), 4)

    async def test_ordinary_migration_keeps_default_budget(self):
        conn = _FakeConnection()
        await apply_transactional_migration(
            conn, "079_runtime_trade_event_journal.sql", "CREATE TABLE t (id INT);"
        )
        self.assertEqual(
            conn.executed,
            [
                ("SET LOCAL lock_timeout = '5s'", ()),
                ("CREATE TABLE t (id INT);", ()),
                (
                    "INSERT INTO schema_migrations(version) VALUES($1)",
                    ("079_runtime_trade_event_journal.sql",),
                ),
            ],
        )


class ConcurrentDropIndexTests(unittest.IsolatedAsyncioTestCase):
    def test_redundant_raw_indexes_registered_and_file_matches(self):
        names = concurrent_drop_index_names(
            "097_raw_redundant_indexes_drop.sql"
        )
        self.assertEqual(
            names,
            (
                "collector_raw_pending_idx",
                "collector_raw_retry_idx",
                "collector_raw_retry_active_idx",
            ),
        )
        sql = (MIGRATIONS_DIR / "097_raw_redundant_indexes_drop.sql").read_text()
        for name in names:
            self.assertIn(f"DROP INDEX CONCURRENTLY IF EXISTS {name};", sql)
        # A drop migration must not also be a build migration.
        self.assertNotIn(
            "097_raw_redundant_indexes_drop.sql", CONCURRENT_INDEX_MIGRATIONS
        )
        for migration in CONCURRENT_DROP_INDEX_MIGRATIONS:
            self.assertTrue((MIGRATIONS_DIR / migration).exists(), migration)

    async def test_drops_run_one_by_one_and_verify_absence(self):
        class Conn(_FakeConnection):
            async def fetchval(self, sql, *args):
                self.executed.append((sql, args))
                return False

        conn = Conn()
        await apply_concurrent_drop_indexes(conn, ("idx_a", "idx_b"))
        statements = [sql for sql, _args in conn.executed]
        self.assertIn("DROP INDEX CONCURRENTLY IF EXISTS idx_a", statements)
        self.assertIn("DROP INDEX CONCURRENTLY IF EXISTS idx_b", statements)
        # Long timeout raised for the drops, ordinary budget restored after.
        self.assertEqual(
            statements[0], f"SET statement_timeout = '{LONG_STATEMENT_TIMEOUT}'"
        )
        self.assertIn(
            f"SET statement_timeout = '{ORDINARY_STATEMENT_TIMEOUT}'", statements
        )

    async def test_surviving_index_fails_closed(self):
        class Conn(_FakeConnection):
            async def fetchval(self, sql, *args):
                return True

        with self.assertRaisesRegex(RuntimeError, "still exists"):
            await apply_concurrent_drop_indexes(Conn(), ("idx_a",))


if __name__ == "__main__":
    unittest.main()


class _DeadlockOnceConnection(_FakeConnection):
    def __init__(self):
        super().__init__(); self.failures = 2
    async def execute(self, sql, *args):
        if sql.startswith("CREATE TABLE") and self.failures:
            self.failures -= 1
            err = Exception("deadlock"); err.sqlstate = "40P01"; raise err
        return await super().execute(sql, *args)


class MigrationLockRetryTests(unittest.IsolatedAsyncioTestCase):
    async def test_deadlock_retries_then_applies_once(self):
        import collector.migrate as migrate
        orig = migrate.asyncio.sleep
        async def no_sleep(_): return None
        migrate.asyncio.sleep = no_sleep
        try:
            conn = _DeadlockOnceConnection()
            await apply_transactional_migration(conn, "079_x.sql", "CREATE TABLE t (id INT);")
        finally:
            migrate.asyncio.sleep = orig
        inserts = [e for e in conn.executed if "INSERT INTO schema_migrations" in e[0]]
        self.assertEqual(len(inserts), 1)
