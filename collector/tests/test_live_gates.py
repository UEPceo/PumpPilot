import os
import unittest
from decimal import Decimal
from unittest import mock

from collector.live_gates import (
    MAINNET_GENESIS_HASH,
    LiveGateError,
    LiveGateState,
    evaluate_live_gate,
    load_live_gate_state,
)


def _armed_state(**overrides):
    values = {
        "account_id": "a" * 36,
        "mode": "armed",
        "cluster": "mainnet-beta",
        "armed_by_user": True,
        "armed_at": "2026-12-09T00:00:00+00:00",
        "max_trade_sol": Decimal("0.5"),
        "max_daily_loss_sol": Decimal("1"),
        "max_open_positions": 1,
        "kill_switch_engaged": False,
        "kill_switch_reason": None,
    }
    values.update(overrides)
    return LiveGateState(**values)


class LiveGateEvaluationTests(unittest.TestCase):
    def test_armed_released_state_is_allowed(self):
        result = evaluate_live_gate(_armed_state())
        self.assertTrue(result["allowed"])
        self.assertEqual(result["reason"], "live_gate_allowed")

    def test_missing_account_denies(self):
        result = evaluate_live_gate(None)
        self.assertFalse(result["allowed"])
        self.assertEqual(result["reason"], "live_gate_account_missing")

    def test_denials_follow_a_deterministic_order(self):
        cases = [
            ({"mode": "disabled"}, "live_gate_mode_not_armed"),
            ({"armed_by_user": False}, "live_gate_not_armed_by_user"),
            ({"armed_at": None}, "live_gate_not_armed_by_user"),
            ({"cluster": "devnet"}, "live_gate_cluster_not_mainnet"),
            ({"cluster": None}, "live_gate_cluster_not_mainnet"),
            ({"max_trade_sol": Decimal("0")}, "live_gate_limits_missing"),
            ({"max_daily_loss_sol": Decimal("0")}, "live_gate_limits_missing"),
            ({"max_open_positions": 0}, "live_gate_limits_missing"),
            ({"kill_switch_engaged": True}, "live_gate_kill_switch_engaged"),
        ]
        for overrides, reason in cases:
            with self.subTest(overrides=overrides):
                result = evaluate_live_gate(_armed_state(**overrides))
                self.assertFalse(result["allowed"])
                self.assertEqual(result["reason"], reason)

    def test_amount_above_max_trade_denies(self):
        result = evaluate_live_gate(_armed_state(), amount_lamports=500_000_001)
        self.assertFalse(result["allowed"])
        self.assertEqual(result["reason"], "live_gate_amount_exceeds_max_trade")
        result = evaluate_live_gate(_armed_state(), amount_lamports=500_000_000)
        self.assertTrue(result["allowed"])

    def test_signing_requires_cluster_env_flag_and_mainnet_account(self):
        env = {
            "PUMPPILOT_EXECUTION_CLUSTER": "mainnet-beta",
            "PUMPPILOT_LIVE_SIGNING_APPROVED": "true",
            "TURNKEY_MAINNET_ACCOUNT_ID": "mainnet-account",
        }
        with mock.patch.dict(os.environ, env, clear=True):
            self.assertTrue(
                evaluate_live_gate(_armed_state(), require_signing=True)["allowed"]
            )
        with mock.patch.dict(os.environ, {}, clear=True):
            result = evaluate_live_gate(_armed_state(), require_signing=True)
            self.assertEqual(result["reason"], "live_gate_cluster_env_not_mainnet")
        with mock.patch.dict(
            os.environ,
            {"PUMPPILOT_EXECUTION_CLUSTER": "mainnet-beta"},
            clear=True,
        ):
            result = evaluate_live_gate(_armed_state(), require_signing=True)
            self.assertEqual(result["reason"], "live_gate_signing_not_approved")
        with mock.patch.dict(
            os.environ,
            {
                "PUMPPILOT_EXECUTION_CLUSTER": "mainnet-beta",
                "PUMPPILOT_LIVE_SIGNING_APPROVED": "true",
            },
            clear=True,
        ):
            result = evaluate_live_gate(_armed_state(), require_signing=True)
            self.assertEqual(result["reason"], "live_gate_turnkey_mainnet_account_missing")

    def test_broadcast_requires_its_own_approval_flag(self):
        with mock.patch.dict(
            os.environ,
            {
                "PUMPPILOT_EXECUTION_CLUSTER": "mainnet-beta",
                "PUMPPILOT_LIVE_SIGNING_APPROVED": "true",
                "TURNKEY_MAINNET_ACCOUNT_ID": "mainnet-account",
            },
            clear=True,
        ):
            result = evaluate_live_gate(_armed_state(), require_broadcast=True)
            self.assertEqual(result["reason"], "live_gate_broadcast_not_approved")
        with mock.patch.dict(
            os.environ,
            {
                "PUMPPILOT_EXECUTION_CLUSTER": "mainnet-beta",
                "PUMPPILOT_LIVE_BROADCAST_APPROVED": "true",
            },
            clear=True,
        ):
            self.assertTrue(
                evaluate_live_gate(_armed_state(), require_broadcast=True)["allowed"]
            )

    def test_mainnet_genesis_hash_is_the_well_known_value(self):
        self.assertEqual(
            MAINNET_GENESIS_HASH, "5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2N9d"
        )


class FakeConn:
    """Minimal asyncpg stand-in: controls + kill switch rows only."""

    def __init__(self, controls=None, kill="default"):
        self.controls = controls or {}
        if kill == "default":
            self.kill = {"engaged": True, "reason": "default_engaged_fail_closed"}
        else:
            self.kill = kill

    async def fetchrow(self, sql, *args):
        if "live_kill_switch" in sql:
            return self.kill
        if args:
            return self.controls.get(args[0])
        return None


class LiveGateLoadTests(unittest.IsolatedAsyncioTestCase):
    async def test_load_returns_none_without_a_control_row(self):
        conn = FakeConn()
        self.assertIsNone(await load_live_gate_state(conn, "missing-account"))

    async def test_load_fails_closed_when_the_kill_switch_row_is_absent(self):
        conn = FakeConn(
            controls={
                "acct": {
                    "account_id": "acct", "mode": "armed", "cluster": "mainnet-beta",
                    "armed_by_user": True, "armed_at": None,
                    "max_trade_sol": Decimal("1"), "max_daily_loss_sol": Decimal("1"),
                    "max_open_positions": 1,
                }
            },
            kill=None,
        )
        state = await load_live_gate_state(conn, "acct")
        self.assertTrue(state.kill_switch_engaged)
        self.assertIsNone(state.kill_switch_reason)

    async def test_load_maps_null_cluster_to_none(self):
        conn = FakeConn(
            controls={
                "acct": {
                    "account_id": "acct", "mode": "disabled", "cluster": None,
                    "armed_by_user": False, "armed_at": None,
                    "max_trade_sol": Decimal("0"), "max_daily_loss_sol": Decimal("0"),
                    "max_open_positions": 0,
                }
            },
            kill={"engaged": True, "reason": "default_engaged_fail_closed"},
        )
        state = await load_live_gate_state(conn, "acct")
        self.assertIsNone(state.cluster)
        self.assertFalse(evaluate_live_gate(state)["allowed"])

    async def test_load_maps_control_and_kill_switch_rows(self):
        conn = FakeConn(
            controls={
                "acct": {
                    "account_id": "acct", "mode": "armed", "cluster": "mainnet-beta",
                    "armed_by_user": True, "armed_at": None,
                    "max_trade_sol": Decimal("0.5"), "max_daily_loss_sol": Decimal("2"),
                    "max_open_positions": 3,
                }
            },
            kill={"engaged": False, "reason": "released_for_test"},
        )
        state = await load_live_gate_state(conn, "acct")
        self.assertIsNotNone(state)
        self.assertEqual(state.max_trade_lamports(), 500_000_000)
        self.assertFalse(state.kill_switch_engaged)
        self.assertEqual(state.kill_switch_reason, "released_for_test")


class LiveGateErrorTests(unittest.TestCase):
    def test_unknown_code_is_rejected(self):
        with self.assertRaises(ValueError):
            LiveGateError("not_a_gate_code")


if __name__ == "__main__":
    unittest.main()
