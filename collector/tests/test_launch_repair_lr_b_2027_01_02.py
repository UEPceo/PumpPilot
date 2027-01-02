"""LR-B anticipatory launch pre-repair (pre-registered 2027-01-02).

Production measurement behind the change (daily-work record
spot-launch-repair-medicion-2027-01-02): launch_repair spends its
whole budget (2,848 attempts/day) with 67 % on 12 "monster" mints
of 122k-993k signatures that never complete; finalisations fell
from 319/371 (26/27 Dec) to 42/1/0. The mature partial pool is 18
mints, all already attempted; the cheap class (create already
decoded, zero-page shortcut, cost ~0) is ~1,189 young mints.

LR-B pre-repairs that class ahead of time: at most one attempt per
hour, only in a poll the pre-registration allows (batch short, no
mature candidate due, or an attempt deferred without consuming a
grant), zero extra pages, main-path budget unchanged. Attribution
is separate by construction: every LR-B attempt is logged in
launch_repair_lr_b_attempts (migration 177) before it runs, and an
LR-B completion writes 'complete_launch_lr_b', never
'complete_launch', so the simultaneity-claim remeasurement keeps
attributing coverage terminals to the claim lever and main-path
launch finalisations to the main path.

One documented deviation from the pre-registration's wording: it
described the pick as "quotable and with proven activity", but
measured live at implementation time both predicates are empty on
this class (0 of 1,378 for each, for structural reasons recorded
in the worker comment), so as admission filters they would make
LR-B inert. The cheap class is the admission; activity only
orders. Every hard bound of the pre-registration is unchanged.
"""
import re
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import AsyncMock, patch

from collector.candidate_discovery import (
    MATURITY_NEAR_CANDLES_1M,
    QUOTABLE_EXISTS_SQL,
)
from collector.worker import (
    LAUNCH_REPAIR_CANDIDATE_SQL,
    LAUNCH_REPAIR_LR_B_CANDIDATE_SQL,
    LAUNCH_REPAIR_LR_B_FETCH_LIMIT,
    LAUNCH_REPAIR_LR_B_MIN_INTERVAL_SECONDS,
    Provider,
    _launch_repair_attempt,
    launch_repair_complete_reason,
    launch_repair_lr_b_due,
    launch_repair_lr_b_enabled,
    launch_repair_lr_b_spare_slot,
)

ROOT = Path(__file__).resolve().parents[2]


def _norm(sql: str) -> str:
    sql = re.sub(r"--[^\n]*", " ", sql)
    return re.sub(r"\s+", " ", sql).strip()


class LrBCandidateSqlTests(unittest.TestCase):
    def test_young_only_below_near_maturity(self):
        sql = _norm(LAUNCH_REPAIR_LR_B_CANDIDATE_SQL)
        self.assertIn(
            f"candles_1m_count<{MATURITY_NEAR_CANDLES_1M}", sql)

    def test_shortcut_shape_required(self):
        # Create already decoded and no persisted oldest yet: the
        # exact shape that makes the attempt take the zero-page
        # batch-9 shortcut.
        sql = _norm(LAUNCH_REPAIR_LR_B_CANDIDATE_SQL)
        self.assertIn("created_anchor.signature IS NOT NULL", sql)
        self.assertIn("p.oldest_signature IS NULL", sql)

    def test_quotable_is_not_an_admission_filter(self):
        # Documented deviation, measured live at implementation
        # time: 0 of 1,378 young created-decoded mints were
        # quotable (quote producers only quote near-gate mints and
        # quotable needs a <120 s quote), so as a filter it would
        # make LR-B inert. The cheap class itself is the admission;
        # known-nonquotable stays excluded via the base predicates.
        sql = _norm(LAUNCH_REPAIR_LR_B_CANDIDATE_SQL)
        self.assertNotIn(_norm(QUOTABLE_EXISTS_SQL), sql)

    def test_base_pool_predicates_kept(self):
        sql = _norm(LAUNCH_REPAIR_LR_B_CANDIDATE_SQL)
        self.assertIn(
            "candidate_state IN ('awaiting_engine_input',"
            "'awaiting_evidence')", sql)
        self.assertIn("l.completeness<>'complete'", sql)
        self.assertIn("NOT IN ('exhausted','failed')", sql)

    def test_activity_orders_but_does_not_filter(self):
        # Same live measurement: 0 of 1,378 had proven activity
        # (buys_m5 needs a liquid PumpSwap pair; fresh unique rides
        # the ~0 dual flow). Activity survives as ordering only,
        # behind closeness to maturity.
        sql = _norm(LAUNCH_REPAIR_LR_B_CANDIDATE_SQL)
        outer = sql[sql.rindex("FROM candidates"):]
        self.assertNotIn("buys_m5 >= 120", outer)
        order = outer[outer.rindex("ORDER BY"):]
        self.assertLess(order.index("candles_1m_count DESC"),
                        order.index("buys_m5 DESC"))

    def test_one_attempt_per_mint_ever(self):
        sql = _norm(LAUNCH_REPAIR_LR_B_CANDIDATE_SQL)
        self.assertIn(
            "NOT EXISTS ( SELECT 1 FROM launch_repair_lr_b_attempts",
            sql)

    def test_no_main_path_tiering_or_promotion(self):
        # LR-B must not reuse the main ordering machinery (tiers,
        # yield, stub classes) and never writes reasons itself.
        sql = _norm(LAUNCH_REPAIR_LR_B_CANDIDATE_SQL)
        self.assertNotIn("repair_tier", sql)
        self.assertNotIn("yield_rank", sql)
        self.assertNotIn("complete_launch", sql)
        self.assertTrue(sql.endswith(f"LIMIT {LAUNCH_REPAIR_LR_B_FETCH_LIMIT}"))

    def test_main_candidate_sql_untouched_by_lr_b(self):
        self.assertNotIn("lr_b", LAUNCH_REPAIR_CANDIDATE_SQL.lower())


class LrBAttributionTests(unittest.TestCase):
    def test_complete_reason_split(self):
        self.assertEqual(
            launch_repair_complete_reason(False), "complete_launch")
        self.assertEqual(
            launch_repair_complete_reason(True), "complete_launch_lr_b")


class LrBSpareSlotTests(unittest.TestCase):
    def test_full_batch_mature_no_deferral_no_spare(self):
        self.assertFalse(launch_repair_lr_b_spare_slot(
            2, 2, [], mature_selected=True))
        self.assertFalse(launch_repair_lr_b_spare_slot(
            2, 2, ["page_budget_resume_next_poll"],
            mature_selected=True))
        self.assertFalse(launch_repair_lr_b_spare_slot(
            2, 2, [None], mature_selected=True))

    def test_short_batch_is_spare(self):
        self.assertTrue(launch_repair_lr_b_spare_slot(
            1, 2, [], mature_selected=True))
        self.assertTrue(launch_repair_lr_b_spare_slot(
            0, 2, [], mature_selected=False))

    def test_no_mature_due_is_spare(self):
        self.assertTrue(launch_repair_lr_b_spare_slot(
            2, 2, [], mature_selected=False))

    def test_no_grant_deferral_is_spare(self):
        self.assertTrue(launch_repair_lr_b_spare_slot(
            2, 2, ["slot_wait_timeout"], mature_selected=True))
        self.assertTrue(launch_repair_lr_b_spare_slot(
            2, 2, ["short_page", "rpc_global_pacing_unavailable"],
            mature_selected=True))


class LrBHourlyCapTests(unittest.TestCase):
    def test_due_from_persisted_log(self):
        now = datetime(2027, 1, 2, 12, 0, tzinfo=timezone.utc)
        self.assertTrue(launch_repair_lr_b_due(None, now))
        self.assertFalse(launch_repair_lr_b_due(
            now - timedelta(
                seconds=LAUNCH_REPAIR_LR_B_MIN_INTERVAL_SECONDS - 1),
            now))
        self.assertTrue(launch_repair_lr_b_due(
            now - timedelta(
                seconds=LAUNCH_REPAIR_LR_B_MIN_INTERVAL_SECONDS),
            now))
        self.assertEqual(LAUNCH_REPAIR_LR_B_MIN_INTERVAL_SECONDS, 3600)


class LrBSwitchTests(unittest.TestCase):
    def test_default_on_explicit_off(self):
        self.assertTrue(launch_repair_lr_b_enabled({}))
        self.assertTrue(launch_repair_lr_b_enabled(
            {"COLLECTOR_LAUNCH_REPAIR_LR_B": "1"}))
        for off in ("0", "false", "no", "off"):
            self.assertFalse(launch_repair_lr_b_enabled(
                {"COLLECTOR_LAUNCH_REPAIR_LR_B": off}))


class _FakeConn:
    def __init__(self, outcome):
        self.outcome = outcome
        self.executes = []

    async def execute(self, sql, *args):
        self.executes.append((sql, args))
        return "UPDATE 1"

    async def fetchrow(self, sql, *args):
        return self.outcome


class _FakeAcquire:
    def __init__(self, conn):
        self.conn = conn

    async def __aenter__(self):
        return self.conn

    async def __aexit__(self, *exc):
        return False


class _FakePool:
    def __init__(self, outcome):
        self.conn = _FakeConn(outcome)

    def acquire(self):
        return _FakeAcquire(self.conn)


def _shortcut_row(cursor_signature=None):
    # The cheap-class shape: create already decoded (created
    # anchor), a generic anchor that also resolves an `oldest`,
    # no persisted oldest in progress. With lr_b=True the attempt
    # must still take the zero-page shortcut; on the main path the
    # same shape pages unless a cursor is already persisted (the
    # batch-9 condition), which the main-path row below carries.
    return {
        "mint": "MintLRb1111111111111111111111111111111111",
        "cursor_signature": cursor_signature,
        "oldest_signature": None,
        "oldest_slot": None,
        "pages_scanned": 0,
        "signatures_scanned": 0,
        "anchor_signature": "anchorSig",
        "anchor_slot": 700,
        "created_anchor_signature": "createSig",
        "created_anchor_slot": 700,
        "candles_1m_count": 3,
    }


class LrBAttemptAttributionTests(unittest.IsolatedAsyncioTestCase):
    async def _run_attempt(self, lr_b, row):
        pool = _FakePool({"completeness": "complete",
                          "decode_status": "decoded"})
        provider = Provider(
            provider_id="solana-public", ws_url="wss://example.invalid",
            http_url="https://example.invalid", bearer_token=None)
        with patch("collector.worker.store_raw_notification",
                   new=AsyncMock(return_value=42)), patch(
                       "collector.worker.decode_and_persist",
                       new=AsyncMock(return_value="decoded")):
            result = await _launch_repair_attempt(
                pool, None, provider, {}, {}, row, lr_b=lr_b)
        completion_updates = [
            args for sql, args in pool.conn.executes
            if "SET last_reason=$2" in sql]
        return result, completion_updates

    async def test_lr_b_completion_writes_its_own_reason(self):
        result, updates = await self._run_attempt(
            lr_b=True, row=_shortcut_row())
        self.assertTrue(result["completed"])
        self.assertEqual(result["reason"], "complete_launch_lr_b")
        self.assertEqual(result["pages"], 0)
        self.assertEqual(len(updates), 1)
        self.assertEqual(updates[0][1], "complete_launch_lr_b")

    async def test_main_completion_reason_unchanged(self):
        result, updates = await self._run_attempt(
            lr_b=False, row=_shortcut_row(cursor_signature="cursorSig"))
        self.assertTrue(result["completed"])
        self.assertEqual(result["reason"], "complete_launch")
        self.assertEqual(result["pages"], 0)
        self.assertEqual(len(updates), 1)
        self.assertEqual(updates[0][1], "complete_launch")


class LrBMigrationTests(unittest.TestCase):
    def test_migration_177_creates_log_table(self):
        path = (ROOT / "collector" / "migrations"
                / "177_launch_repair_lr_b_attempts.sql")
        sql = path.read_text(encoding="utf-8")
        self.assertIn(
            "CREATE TABLE IF NOT EXISTS launch_repair_lr_b_attempts",
            sql)
        self.assertIn("attempted_at TIMESTAMPTZ", sql)
        self.assertIn("outcome_reason TEXT", sql)

    def test_migrate_requires_lr_b_schema(self):
        text = (ROOT / "collector" / "migrate.py").read_text(
            encoding="utf-8")
        self.assertIn('("launch_repair_lr_b_attempts", "mint")', text)
        self.assertIn(
            '("launch_repair_lr_b_attempts", "attempted_at")', text)


if __name__ == "__main__":
    unittest.main()
