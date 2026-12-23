import unittest
from uuid import uuid4

from collector.live_execution_journal import (
    validate_event,
    validate_execution_request,
    validate_status_transition,
)

ACCOUNT_ID = str(uuid4())
WALLET = "W" * 44
POOL = "P" * 44
MINT = "M" * 44
TOKEN = "T" * 44
SOL = "So11111111111111111111111111111111111111112"


def _buy_request(**overrides):
    request = {
        "execution_id": str(uuid4()),
        "idempotency_key": f"live-test-{uuid4()}",
        "account_id": ACCOUNT_ID,
        "cluster": "mainnet-beta",
        "wallet": WALLET,
        "venue": "jupiter",
        "leg": "buy",
        "pool": "JUP6LkbZbjS1jKKwapdHNy74zcZ3tLUZoi5QNyVTaV4",
        "input_mint": SOL,
        "output_mint": MINT,
        "input_amount_raw": "1000000",
        "minimum_output_raw": "900000",
        "request_evidence": {"decision_digest": "a" * 64},
    }
    request.update(overrides)
    return request


class LiveJournalRequestTests(unittest.TestCase):
    def test_valid_buy_and_sell_requests_pass(self):
        self.assertEqual(validate_execution_request(_buy_request())["leg"], "buy")
        sell = _buy_request(
            leg="sell", input_mint=MINT, output_mint=SOL,
            closes_execution_id=str(uuid4()),
        )
        self.assertEqual(validate_execution_request(sell)["leg"], "sell")

    def test_rejects_non_mainnet_cluster(self):
        with self.assertRaisesRegex(ValueError, "must_be_mainnet"):
            validate_execution_request(_buy_request(cluster="devnet"))

    def test_sell_requires_a_closes_execution_id(self):
        with self.assertRaisesRegex(ValueError, "sell_requires_closes"):
            validate_execution_request(_buy_request(leg="sell", input_mint=MINT, output_mint=SOL))
        with self.assertRaisesRegex(ValueError, "cannot_close_itself"):
            request = _buy_request(leg="sell", input_mint=MINT, output_mint=SOL)
            request["closes_execution_id"] = request["execution_id"]
            validate_execution_request(request)

    def test_buy_must_not_close_an_execution(self):
        with self.assertRaisesRegex(ValueError, "buy_must_not_close"):
            validate_execution_request(_buy_request(closes_execution_id=str(uuid4())))

    def test_rejects_unknown_venue_leg_and_bad_amounts(self):
        with self.assertRaisesRegex(ValueError, "venue_invalid"):
            validate_execution_request(_buy_request(venue="raydium"))
        with self.assertRaisesRegex(ValueError, "leg_invalid"):
            validate_execution_request(_buy_request(leg="hold"))
        with self.assertRaisesRegex(ValueError, "input_amount_raw_invalid"):
            validate_execution_request(_buy_request(input_amount_raw="0"))
        with self.assertRaisesRegex(ValueError, "mints_must_differ"):
            validate_execution_request(_buy_request(output_mint=SOL))

    def test_rejects_sensitive_request_evidence(self):
        with self.assertRaisesRegex(ValueError, "sensitive_request_evidence"):
            validate_execution_request(
                _buy_request(request_evidence={"api_key": "secret"})
            )

    def test_rejects_short_idempotency_key(self):
        with self.assertRaisesRegex(ValueError, "idempotency_key_invalid"):
            validate_execution_request(_buy_request(idempotency_key="short"))


class LiveJournalTransitionTests(unittest.TestCase):
    def test_forward_only_graph_with_failed_before_broadcast_and_unknown_after(self):
        for current, allowed in {
            "planned": {"signed", "failed", "unknown"},
            "signed": {"simulated", "failed", "unknown"},
            "simulated": {"broadcast", "failed", "unknown"},
            "broadcast": {"finalized", "failed", "unknown"},
            "finalized": {"reconciled", "unknown"},
            "reconciled": set(),
            "failed": set(),
            "unknown": {"finalized", "failed"},
        }.items():
            for nxt in allowed:
                validate_status_transition(current, nxt)
            for nxt in {"planned", "signed", "simulated", "broadcast", "finalized", "reconciled", "failed", "unknown"} - allowed - {current}:
                with self.subTest(current=current, nxt=nxt):
                    with self.assertRaisesRegex(ValueError, "transition_not_allowed"):
                        validate_status_transition(current, nxt)

    def test_reconciled_is_terminal(self):
        with self.assertRaisesRegex(ValueError, "transition_not_allowed"):
            validate_status_transition("reconciled", "failed")


class LiveJournalEventTests(unittest.TestCase):
    def test_allows_live_event_types_and_rejects_devnet_ones(self):
        for event_type in ("plan_reserved", "gate_passed", "gate_denied", "turnkey_signed",
                           "unsigned_dual_simulation_passed",
                           "dual_simulation_passed", "broadcast_accepted", "provider_finalized",
                           "balances_reconciled", "execution_failed", "recovery_observed"):
            validate_event(event_type, "dual_rpc", {"slot": 1})
        with self.assertRaisesRegex(ValueError, "event_type_not_allowed"):
            validate_event("paper_fill_created", "local", {})

    def test_rejects_sensitive_event_payloads(self):
        with self.assertRaisesRegex(ValueError, "sensitive_event_payload"):
            validate_event("plan_reserved", "local", {"private_key": "x"})


if __name__ == "__main__":
    unittest.main()
