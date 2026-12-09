import unittest
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from decimal import Decimal

from collector.live_arm import (
    LiveArmError,
    _arm,
    _disarm,
    _engage_kill,
    _release_kill,
    _set_limits,
    _status,
)


class FakeConn:
    """In-memory stand-in for the live_gates/live_arm SQL."""

    def __init__(self):
        self.controls = {}
        self.kill = {
            "engaged": True, "reason": "default_engaged_fail_closed",
            "engaged_by": "system", "engaged_at": datetime(2026, 12, 9, tzinfo=timezone.utc),
            "released_by": None, "released_at": None,
        }
        self.audit = []

    @asynccontextmanager
    async def transaction(self):
        yield

    async def fetchrow(self, sql, *args):
        if "live_kill_switch" in sql:
            return dict(self.kill)
        if "live_execution_controls" in sql and args:
            row = self.controls.get(args[0])
            return dict(row) if row else None
        return None

    async def fetch(self, sql, *args):
        if "RETURNING account_id" in sql:
            disarmed = [
                {"account_id": account_id}
                for account_id, row in self.controls.items()
                if row["mode"] == "armed"
            ]
            for row in disarmed:
                self.controls[row["account_id"]]["mode"] = "disabled"
                self.controls[row["account_id"]]["armed_by_user"] = False
                self.controls[row["account_id"]]["armed_at"] = None
            return disarmed
        return []

    async def execute(self, sql, *args):
        if sql.strip().startswith("INSERT INTO live_execution_audit"):
            self.audit.append({
                "account_id": args[0], "actor": args[1], "action": args[2],
                "reason": args[3], "details": args[4],
            })
            return "INSERT 0 1"
        if "UPDATE live_kill_switch" in sql and "engaged=TRUE" in sql:
            self.kill.update({
                "engaged": True, "reason": args[0], "engaged_by": args[1],
                "engaged_at": datetime.now(timezone.utc),
                "released_by": None, "released_at": None,
            })
            return "UPDATE 1"
        if "UPDATE live_kill_switch" in sql and "engaged=FALSE" in sql:
            self.kill.update({
                "engaged": False, "released_by": args[0],
                "released_at": datetime.now(timezone.utc),
            })
            return "UPDATE 1"
        if "UPDATE live_execution_controls" in sql:
            account_id = args[0]
            row = self.controls.get(account_id)
            if row is None:
                return "UPDATE 0"
            if "SET max_trade_sol" in sql:
                row["max_trade_sol"] = args[1]
                row["max_daily_loss_sol"] = args[2]
                row["max_open_positions"] = args[3]
            elif "SET mode='armed'" in sql:
                row["mode"] = "armed"
                row["armed_by_user"] = True
                row["armed_at"] = datetime.now(timezone.utc)
            elif "SET mode='disabled'" in sql:
                row["mode"] = "disabled"
                row["armed_by_user"] = False
                row["armed_at"] = None
            return "UPDATE 1"
        raise AssertionError(f"unexpected SQL: {sql!r}")


def _control_row(**overrides):
    row = {
        "account_id": "acct-1", "mode": "disabled", "cluster": "mainnet-beta",
        "armed_by_user": False, "armed_at": None,
        "max_trade_sol": Decimal("0"), "max_daily_loss_sol": Decimal("0"),
        "max_open_positions": 0,
    }
    row.update(overrides)
    return row


class LiveArmTests(unittest.IsolatedAsyncioTestCase):
    async def test_arm_requires_released_kill_switch_and_limits(self):
        conn = FakeConn()
        conn.controls["acct-1"] = _control_row(
            max_trade_sol=Decimal("0.5"), max_daily_loss_sol=Decimal("1"),
            max_open_positions=1,
        )
        with self.assertRaises(LiveArmError) as ctx:
            await _arm(conn, account_id="acct-1", operator="op", reason="test arm")
        self.assertEqual(str(ctx.exception), "live_arm_kill_switch_engaged")
        conn.kill["engaged"] = False
        result = await _arm(conn, account_id="acct-1", operator="op", reason="test arm")
        self.assertEqual(result["status"], "armed")
        self.assertEqual(conn.controls["acct-1"]["mode"], "armed")
        self.assertEqual(
            [row["action"] for row in conn.audit], ["armed"],
        )

    async def test_arm_refuses_without_limits(self):
        conn = FakeConn()
        conn.controls["acct-1"] = _control_row()
        conn.kill["engaged"] = False
        with self.assertRaises(LiveArmError) as ctx:
            await _arm(conn, account_id="acct-1", operator="op", reason="test arm")
        self.assertEqual(str(ctx.exception), "live_arm_limits_missing")

    async def test_arm_refuses_a_missing_account(self):
        conn = FakeConn()
        conn.kill["engaged"] = False
        with self.assertRaises(LiveArmError) as ctx:
            await _arm(conn, account_id="nope", operator="op", reason="test arm")
        self.assertEqual(str(ctx.exception), "live_arm_account_missing")

    async def test_engage_kill_disarms_everything_and_release_does_not_rearm(self):
        conn = FakeConn()
        conn.controls["acct-1"] = _control_row(
            mode="armed", armed_by_user=True,
            armed_at=datetime.now(timezone.utc),
            max_trade_sol=Decimal("0.5"), max_daily_loss_sol=Decimal("1"),
            max_open_positions=1,
        )
        conn.kill["engaged"] = False
        result = await _engage_kill(conn, operator="op", reason="stop everything")
        self.assertEqual(result["status"], "kill_switch_engaged")
        self.assertEqual(result["disarmed_accounts"], 1)
        self.assertTrue(conn.kill["engaged"])
        self.assertEqual(conn.controls["acct-1"]["mode"], "disabled")
        actions = [row["action"] for row in conn.audit]
        self.assertIn("kill_switch_engaged", actions)
        self.assertIn("disarmed", actions)
        await _release_kill(conn, operator="op", reason="resume prep")
        self.assertFalse(conn.kill["engaged"])
        self.assertEqual(conn.controls["acct-1"]["mode"], "disabled")

    async def test_release_kill_refuses_when_already_released(self):
        conn = FakeConn()
        conn.kill["engaged"] = False
        with self.assertRaises(LiveArmError) as ctx:
            await _release_kill(conn, operator="op", reason="twice")
        self.assertEqual(str(ctx.exception), "live_arm_kill_switch_already_released")

    async def test_set_limits_and_disarm_write_audit_rows(self):
        conn = FakeConn()
        conn.controls["acct-1"] = _control_row(mode="armed", armed_by_user=True)
        result = await _set_limits(
            conn, account_id="acct-1", operator="op", reason="set limits",
            max_trade_sol=Decimal("0.5"), max_daily_loss_sol=Decimal("1"),
            max_open_positions=2,
        )
        self.assertEqual(result["status"], "limits_set")
        self.assertEqual(conn.controls["acct-1"]["max_open_positions"], 2)
        result = await _disarm(conn, account_id="acct-1", operator="op", reason="stand down")
        self.assertEqual(result["status"], "disarmed")
        self.assertEqual(conn.controls["acct-1"]["mode"], "disabled")
        self.assertEqual(
            [row["action"] for row in conn.audit], ["limits_set", "disarmed"],
        )

    async def test_set_limits_refuses_a_missing_account(self):
        conn = FakeConn()
        with self.assertRaises(LiveArmError) as ctx:
            await _set_limits(
                conn, account_id="nope", operator="op", reason="set limits",
                max_trade_sol=Decimal("0.5"), max_daily_loss_sol=Decimal("1"),
                max_open_positions=2,
            )
        self.assertEqual(str(ctx.exception), "live_arm_account_missing")

    async def test_status_reports_gate_reason(self):
        conn = FakeConn()
        conn.controls["acct-1"] = _control_row()
        status = await _status(conn, "acct-1")
        self.assertTrue(status["kill_switch_engaged"])
        self.assertEqual(status["account"]["mode"], "disabled")
        self.assertFalse(status["account"]["gate_allowed"])
        self.assertEqual(status["account"]["gate_reason"], "live_gate_mode_not_armed")
        status = await _status(conn, None)
        self.assertNotIn("account", status)


if __name__ == "__main__":
    unittest.main()
