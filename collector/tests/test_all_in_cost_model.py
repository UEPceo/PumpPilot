import hashlib
import json
import unittest
from uuid import uuid4

from collector.all_in_cost_model import (
    AttemptCostError, aggregate_trade_attempt_costs,
    apply_all_in_attempt_costs, persist_attempt_cost, seal_live_closed_trade_outcome,
    validate_attempt_cost,
)


def digest(value):
    encoded = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def seal(raw):
    if isinstance(raw.get("not_landed_proof"), dict):
        raw["not_landed_proof_sha256"] = digest(raw["not_landed_proof"])
    raw.pop("evidence_sha256", None)
    raw["evidence_sha256"] = digest(raw)
    return raw


def attempt(**overrides):
    raw = {
        "trade_id": "trade-1",
        "attempt_id": "attempt-1",
        "status": "confirmed_success",
        "meta_fee_lamports": 10_000,
        "priority_fee_lamports": 4_000,
        "jito_tip_paid_lamports": 2_000,
        "rent_deposit_lamports": 2_039_280,
        "rent_refund_lamports": 0,
        "prior_rent_balance_lamports": 0,
        "transaction_error": None,
        "slot": 100,
        "observed_at": "2026-12-12T08:00:00Z",
        "provider_count": 2,
        "provider_agreement": True,
        "dual_rpc_reconciled": True,
        "attempt_cost_evidence_complete": True,
        "meta_fee_source": "finalized_transaction_meta",
        "priority_fee_source": "finalized_compute_budget_message",
        "jito_tip_evidence_complete": True,
        "jito_tip_source": "finalized_system_program_transfer_instructions",
        "rent_evidence_complete": True,
        "rent_source": "finalized_system_create_and_token_close_instructions",
    }
    raw.update(overrides)
    return seal(raw)


class _MemoryAttemptCostConn:
    def __init__(self):
        self.rows = {}

    async def fetchrow(self, query, trade_id, attempt_id):
        row = self.rows.get((trade_id, attempt_id))
        return dict(row) if row else None

    async def execute(self, query, trade_id, attempt_id, status, manifest_json,
                      evidence_sha256, realized_cost, signature, leg):
        self.rows.setdefault((trade_id, attempt_id), {
            "status": status, "manifest": json.loads(manifest_json),
            "evidence_sha256": evidence_sha256, "signature": signature, "leg": leg,
        })
        return "INSERT 0 1"


class _MemoryCloseoutTransaction:
    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False


class _MemoryLiveCloseoutConn:
    def __init__(self, executions, attempts):
        self.executions = executions
        self.attempts = attempts
        self.trade_manifest = None
        self.outcome = None

    def transaction(self):
        return _MemoryCloseoutTransaction()

    async def fetch(self, query, trade_id):
        if "FROM live_executions" in query:
            return [dict(row) for row in self.executions]
        if "FROM paper_attempt_costs" in query:
            return [dict(row) for row in self.attempts]
        raise AssertionError("unexpected fetch query")

    async def fetchrow(self, query, *args):
        if "SELECT execution_id FROM live_executions" in query:
            return {"execution_id": args[0]}
        if "FROM trade_cost_manifests" in query:
            return dict(self.trade_manifest) if self.trade_manifest else None
        if "FROM live_closed_trade_outcomes" in query:
            return dict(self.outcome) if self.outcome else None
        raise AssertionError("unexpected fetchrow query")

    async def execute(self, query, *args):
        if "INSERT INTO trade_cost_manifests" in query:
            (trade_id, account_id, digest, manifest_json, count, gross,
             success_cost, failed_cost, net, entry_notional) = args
            self.trade_manifest = {
                "manifest_digest": digest, "manifest": json.loads(manifest_json),
            }
        elif "INSERT INTO live_closed_trade_outcomes" in query:
            (trade_id, account_id, buy_id, sell_id, digest, gross, net,
             entry_notional, return_fraction, rent_locked) = args
            self.outcome = {
                "manifest_digest": digest, "gross_lamports": gross,
                "net_lamports": net, "entry_notional_lamports": entry_notional,
                "sell_execution_id": sell_id,
                "rent_still_locked_lamports": rent_locked,
            }
        else:
            raise AssertionError("unexpected execute query")
        return "INSERT 0 1"


class AllInAttemptCostTests(unittest.IsolatedAsyncioTestCase):
    async def test_live_closeout_requires_exact_attempt_set_and_seals_outcome(self):
        buy_id, sell_id = str(uuid4()), str(uuid4())
        account_id = uuid4()
        buy_manifest = attempt(
            trade_id=buy_id, attempt_id=buy_id, signature="buy-signature",
            leg="buy", wallet="wallet", rent_refund_lamports=2_039_280,
            last_valid_block_height=500,
            recent_blockhash="11111111111111111111111111111111",
        )
        sell_manifest = attempt(
            trade_id=buy_id, attempt_id=sell_id, signature="sell-signature",
            leg="sell", wallet="wallet", rent_deposit_lamports=0,
            rent_refund_lamports=0, last_valid_block_height=501,
            recent_blockhash="11111111111111111111111111111111",
        )
        executions = [
            {
                "execution_id": buy_id, "account_id": account_id, "leg": "buy",
                "status": "reconciled", "signature": "buy-signature",
                "closes_execution_id": None, "input_amount_raw": "100000000",
                "last_valid_block_height": 500,
                "recent_blockhash": "11111111111111111111111111111111",
                "final_evidence": {
                    "all_in_cost_complete": True, "attempt_status": "confirmed_success",
                    "input_amount_raw": "100000000",
                },
                "created_at": "2026-12-20T12:00:00Z",
            },
            {
                "execution_id": sell_id, "account_id": account_id, "leg": "sell",
                "status": "reconciled", "signature": "sell-signature",
                "closes_execution_id": buy_id, "input_amount_raw": "5000000",
                "last_valid_block_height": 501,
                "recent_blockhash": "11111111111111111111111111111111",
                "final_evidence": {
                    "all_in_cost_complete": True, "attempt_status": "confirmed_success",
                    "actual_output_amount_raw": "110000000",
                },
                "created_at": "2026-12-20T12:01:00Z",
            },
        ]
        conn = _MemoryLiveCloseoutConn(
            executions,
            [{"attempt_id": buy_id, "manifest": buy_manifest},
             {"attempt_id": sell_id, "manifest": sell_manifest}],
        )
        sealed = await seal_live_closed_trade_outcome(
            conn, buy_execution_id=buy_id, sell_execution_id=sell_id,
        )
        self.assertIsNotNone(sealed)
        self.assertEqual(sealed["gross_lamports"], 10_000_000)
        self.assertEqual(conn.outcome["manifest_digest"], sealed["manifest_digest"])
        self.assertEqual(conn.outcome["rent_still_locked_lamports"], 0)

        conn.attempts.pop()
        incomplete = await seal_live_closed_trade_outcome(
            conn, buy_execution_id=buy_id, sell_execution_id=sell_id,
        )
        self.assertIsNone(incomplete)

    async def test_attempt_persistence_reuses_identical_landed_facts_after_restart(self):
        conn = _MemoryAttemptCostConn()
        first = attempt(signature="sig-1", leg="buy")
        await persist_attempt_cost(conn, first)
        retry = attempt(
            signature="sig-1", leg="buy",
            observed_at="2026-12-12T08:05:00Z",
        )
        await persist_attempt_cost(conn, retry)
        stored = conn.rows[("trade-1", "attempt-1")]["manifest"]
        self.assertEqual(stored["observed_at"], "2026-12-12T08:00:00Z")
        changed = attempt(
            signature="sig-1", leg="buy", priority_fee_lamports=4_001,
        )
        with self.assertRaisesRegex(AttemptCostError, "attempt_cost_idempotency_conflict"):
            await persist_attempt_cost(conn, changed)

    def test_completeness_flags_without_component_provenance_fail_closed(self):
        cases = (
            ("meta_fee_source", "attempt_meta_fee_provenance_missing"),
            ("priority_fee_source", "attempt_priority_fee_provenance_missing"),
            ("jito_tip_evidence_complete", "attempt_jito_evidence_incomplete"),
            ("rent_evidence_complete", "attempt_rent_evidence_incomplete"),
        )
        for field, expected in cases:
            with self.subTest(field=field):
                raw = attempt()
                raw.pop("evidence_sha256", None)
                raw.pop(field, None)
                raw = seal(raw)
                with self.assertRaisesRegex(AttemptCostError, expected):
                    validate_attempt_cost(raw)

    def test_priority_fee_is_included_in_meta_fee_not_double_counted(self):
        row = validate_attempt_cost(attempt())
        self.assertEqual(row.base_fee_lamports, 6_000)
        self.assertEqual(row.total_network_fee_lamports, 10_000)
        self.assertEqual(row.cash_cost_lamports, 2_051_280)

    def test_landed_failed_transaction_pays_network_fee_but_no_state_change_costs(self):
        rows = aggregate_trade_attempt_costs([
            attempt(status="confirmed_failure",
                    transaction_error={"InstructionError": [1, "Custom"]},
                    jito_tip_paid_lamports=0, rent_deposit_lamports=0,
                    rent_refund_lamports=0,
                    jito_tip_source="finalized_failed_transaction_atomic_rollback",
                    rent_source="finalized_failed_transaction_atomic_rollback")
        ])
        self.assertEqual(rows[0].landed_failures, 1)
        self.assertEqual(rows[0].total_network_fee_lamports, 10_000)
        self.assertEqual(rows[0].all_in_cash_cost_lamports, 10_000)

    def test_landed_failed_transaction_rejects_tip_or_rent_state_changes(self):
        for field in ("jito_tip_paid_lamports", "rent_deposit_lamports", "rent_refund_lamports"):
            with self.subTest(field=field):
                with self.assertRaisesRegex(AttemptCostError, "failed_attempt_has_state_change_costs"):
                    validate_attempt_cost(attempt(
                        status="confirmed_failure",
                        transaction_error={"InstructionError": [1, "Custom"]},
                        jito_tip_source="finalized_failed_transaction_atomic_rollback",
                        rent_source="finalized_failed_transaction_atomic_rollback",
                        **{field: 1},
                    ))

    def test_confirmed_not_landed_is_zero_only_with_dual_rpc_proof(self):
        raw = attempt(
            status="confirmed_not_landed",
            meta_fee_lamports=0,
            priority_fee_lamports=0,
            jito_tip_paid_lamports=0,
            rent_deposit_lamports=0,
            rent_refund_lamports=0,
            signature="sig-not-landed", recent_blockhash="11111111111111111111111111111111", slot=600,
            observed_at="2026-12-12T08:01:00Z",
            not_landed_proof={
                "provider_a": "provider-a", "provider_b": "provider-b",
                "signature": "sig-not-landed", "status_a": None, "status_b": None,
                "recent_blockhash": "11111111111111111111111111111111",
                "genesis_hash": "5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2N9d",
                "commitment": "finalized", "search_transaction_history": True,
                "last_valid_block_height": 500,
                "finalized_block_height_a": 501, "finalized_block_height_b": 502,
                "finalized_slot_a": 600, "finalized_slot_b": 601,
                "checked_at": "2026-12-12T08:01:00Z",
            },
        )
        self.assertEqual(validate_attempt_cost(raw).cash_cost_lamports, 0)
        raw["not_landed_proof"] = False
        with self.assertRaisesRegex(AttemptCostError, "not_landed_proof_missing"):
            validate_attempt_cost(raw)


    def test_attempt_digest_binds_every_cost_field(self):
        raw = attempt()
        raw["jito_tip_paid_lamports"] += 1
        with self.assertRaisesRegex(AttemptCostError, "attempt_evidence_digest_mismatch"):
            validate_attempt_cost(raw)

    def test_not_landed_proof_digest_binds_provider_observations(self):
        raw = attempt(
            status="confirmed_not_landed",
            meta_fee_lamports=0, priority_fee_lamports=0,
            jito_tip_paid_lamports=0, rent_deposit_lamports=0,
            rent_refund_lamports=0,
            signature="sig-not-landed",
            recent_blockhash="11111111111111111111111111111111", slot=600,
            observed_at="2026-12-12T08:01:00Z",
            not_landed_proof={
                "provider_a": "provider-a", "provider_b": "provider-b",
                "signature": "sig-not-landed", "status_a": None, "status_b": None,
                "recent_blockhash": "11111111111111111111111111111111",
                "genesis_hash": "5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2N9d",
                "commitment": "finalized", "search_transaction_history": True,
                "last_valid_block_height": 500,
                "finalized_block_height_a": 501, "finalized_block_height_b": 502,
                "finalized_slot_a": 600, "finalized_slot_b": 601,
                "checked_at": "2026-12-12T08:01:00Z",
            },
        )
        raw["not_landed_proof"]["provider_b"] = "provider-c"
        with self.assertRaisesRegex(AttemptCostError, "not_landed_proof_digest_invalid"):
            validate_attempt_cost(raw)

    def test_unknown_outcome_never_becomes_zero_cost(self):
        with self.assertRaisesRegex(AttemptCostError, "attempt_outcome_unknown"):
            validate_attempt_cost(attempt(status="unknown"))

    def test_missing_fee_fields_fail_closed(self):
        raw = attempt()
        del raw["priority_fee_lamports"]
        with self.assertRaisesRegex(AttemptCostError, "priority_fee_lamports_invalid"):
            validate_attempt_cost(raw)

    def test_rent_refund_reduces_cash_cost_and_locked_rent(self):
        rows = aggregate_trade_attempt_costs([
            attempt(rent_deposit_lamports=2_000, rent_refund_lamports=1_500)
        ])
        self.assertEqual(rows[0].rent_still_locked_lamports, 500)
        self.assertEqual(rows[0].all_in_cash_cost_lamports, 10_000 + 2_000 + 2_000 - 1_500)

    def test_duplicate_attempt_is_rejected(self):
        with self.assertRaisesRegex(AttemptCostError, "duplicate_attempt_id"):
            aggregate_trade_attempt_costs([attempt(), attempt()])

    def test_all_in_net_pnl_includes_failed_attempts(self):
        rows = [
            attempt(attempt_id="failed", status="confirmed_failure",
                    transaction_error={"InstructionError": [0, "Custom"]},
                    rent_deposit_lamports=0, jito_tip_paid_lamports=0,
                    jito_tip_source="finalized_failed_transaction_atomic_rollback",
                    rent_source="finalized_failed_transaction_atomic_rollback"),
            attempt(attempt_id="success", status="confirmed_success",
                    rent_deposit_lamports=0, jito_tip_paid_lamports=0),
        ]
        result = apply_all_in_attempt_costs({"trade-1": 500_000}, rows)
        self.assertEqual(result["trade-1"]["realized_attempt_cost_lamports"], 20_000)
        self.assertEqual(result["trade-1"]["net_after_realized_attempt_cost_lamports"], 480_000)

    def test_locked_rent_is_cash_requirement_not_realized_pnl_loss(self):
        raw = attempt(rent_refund_lamports=0)
        result = apply_all_in_attempt_costs({"trade-1": 500_000}, [raw])
        row = result["trade-1"]
        self.assertEqual(row["realized_attempt_cost_lamports"], 12_000)
        self.assertEqual(row["all_in_attempt_cash_requirement_lamports"], 2_051_280)
        self.assertEqual(row["rent_still_locked_lamports"], 2_039_280)
        self.assertEqual(row["net_after_realized_attempt_cost_lamports"], 488_000)

    def test_costs_without_closed_trade_result_are_not_dropped(self):
        with self.assertRaisesRegex(AttemptCostError, "costs_without_closed_trade_pnl"):
            apply_all_in_attempt_costs({"trade-2": 1}, [attempt()])


if __name__ == "__main__":
    unittest.main()
