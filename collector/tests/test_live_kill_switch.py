import unittest
import uuid
from contextlib import asynccontextmanager

from collector.live_kill_switch import (
    decide_kill_switch,
    engage_kill_switch,
    kill_switch_status,
    release_kill_switch,
    validate_operator_reason,
)

OPERATOR = "operator-name"
REASON = "halt live calibration after provider incident"


def _switch_row(**overrides):
    row = {
        "engaged": True,
        "reason": "default_engaged_fail_closed",
        "engaged_by": "system",
        "engaged_at": None,
        "released_by": None,
        "released_at": None,
    }
    row.update(overrides)
    return row


class _FakeTransaction:
    async def __aenter__(self):
        return None

    async def __aexit__(self, *exc):
        return False


class FakeConn:
    """Minimal asyncpg stand-in: kill-switch row + armed accounts."""

    def __init__(self, switch="default", armed=None):
        self.switch = None if switch is None else (
            _switch_row() if switch == "default" else switch
        )
        self.armed = armed or []
        self.executed = []

    def transaction(self):
        return _FakeTransaction()

    async def fetchrow(self, sql, *args):
        if "live_kill_switch" in sql:
            return self.switch
        return None

    async def fetch(self, sql, *args):
        if "live_execution_controls" in sql:
            return [{"account_id": a} for a in self.armed]
        return []

    async def execute(self, sql, *args):
        self.executed.append((sql, args))
        if "UPDATE live_kill_switch" in sql:
            if "engaged=TRUE" in sql:
                self.switch.update(
                    {
                        "engaged": True,
                        "reason": args[0],
                        "engaged_by": args[1],
                        "released_by": None,
                        "released_at": None,
                    }
                )
            else:
                self.switch.update(
                    {"engaged": False, "released_by": args[0]}
                )
        return "OK"


class FakePool:
    def __init__(self, conn):
        self.conn = conn

    @asynccontextmanager
    async def acquire(self):
        yield self.conn


class KillSwitchDecisionTests(unittest.TestCase):
    def test_engage_from_released_and_release_from_engaged(self):
        self.assertEqual(decide_kill_switch("engage", engaged=False), "engaged")
        self.assertEqual(decide_kill_switch("release", engaged=True), "released")

    def test_no_op_when_already_in_the_requested_state(self):
        self.assertEqual(
            decide_kill_switch("engage", engaged=True), "already_engaged"
        )
        self.assertEqual(
            decide_kill_switch("release", engaged=False), "already_released"
        )

    def test_unknown_action_fails_closed(self):
        with self.assertRaises(ValueError):
            decide_kill_switch("panic", engaged=False)

    def test_operator_and_reason_bounds(self):
        validate_operator_reason(OPERATOR, REASON)
        for operator, reason in [
            ("op", REASON),
            (OPERATOR, "short"),
            (OPERATOR, "has\nnewline"),
            (None, REASON),
            (OPERATOR, None),
        ]:
            with self.subTest(operator=operator, reason=reason):
                with self.assertRaises(ValueError):
                    validate_operator_reason(operator, reason)


class KillSwitchFlowTests(unittest.IsolatedAsyncioTestCase):
    async def test_engage_disarms_armed_accounts_and_audits(self):
        armed = [uuid.uuid4(), uuid.uuid4()]
        conn = FakeConn(switch=_switch_row(engaged=False), armed=armed)
        result = await engage_kill_switch(
            FakePool(conn), operator=OPERATOR, reason=REASON
        )
        self.assertEqual(result["status"], "engaged")
        self.assertTrue(result["engaged"])
        self.assertEqual(result["disarmed_accounts"], [str(a) for a in armed])
        sql_text = "\n".join(sql for sql, _ in conn.executed)
        self.assertEqual(sql_text.count("UPDATE live_execution_controls"), 2)
        self.assertEqual(sql_text.count("INSERT INTO live_arming_events"), 2)
        self.assertEqual(sql_text.count("INSERT INTO live_kill_switch_events"), 1)
        event_args = next(
            args for sql, args in conn.executed
            if "INSERT INTO live_kill_switch_events" in sql
        )
        self.assertEqual(event_args[2], 2)

    async def test_engage_when_already_engaged_still_disarms(self):
        # Arming does not read the switch, so a repeated engage must
        # sweep accounts armed after the first engage.
        armed = [uuid.uuid4()]
        conn = FakeConn(switch=_switch_row(engaged=True), armed=armed)
        result = await engage_kill_switch(
            FakePool(conn), operator=OPERATOR, reason=REASON
        )
        self.assertEqual(result["status"], "engaged")
        self.assertEqual(result["disarmed_accounts"], [str(armed[0])])

    async def test_release_does_not_touch_arming(self):
        conn = FakeConn(switch=_switch_row(engaged=True), armed=[uuid.uuid4()])
        result = await release_kill_switch(
            FakePool(conn), operator=OPERATOR, reason=REASON
        )
        self.assertEqual(result["status"], "released")
        self.assertFalse(result["engaged"])
        self.assertEqual(result["disarmed_accounts"], [])
        sql_text = "\n".join(sql for sql, _ in conn.executed)
        self.assertNotIn("live_execution_controls", sql_text)
        self.assertNotIn("live_arming_events", sql_text)
        self.assertEqual(sql_text.count("INSERT INTO live_kill_switch_events"), 1)

    async def test_release_when_already_released_writes_nothing(self):
        conn = FakeConn(switch=_switch_row(engaged=False))
        result = await release_kill_switch(
            FakePool(conn), operator=OPERATOR, reason=REASON
        )
        self.assertEqual(result["status"], "already_released")
        self.assertEqual(conn.executed, [])

    async def test_missing_switch_row_fails_closed(self):
        conn = FakeConn(switch=None)
        with self.assertRaises(ValueError):
            await engage_kill_switch(FakePool(conn), operator=OPERATOR, reason=REASON)
        with self.assertRaises(ValueError):
            await release_kill_switch(FakePool(conn), operator=OPERATOR, reason=REASON)
        with self.assertRaises(ValueError):
            await kill_switch_status(FakePool(conn))

    async def test_status_reports_the_row(self):
        conn = FakeConn(switch=_switch_row(engaged=False, released_by=OPERATOR))
        result = await kill_switch_status(FakePool(conn))
        self.assertEqual(result["status"], "status")
        self.assertFalse(result["engaged"])
        self.assertEqual(result["released_by"], OPERATOR)


if __name__ == "__main__":
    unittest.main()
