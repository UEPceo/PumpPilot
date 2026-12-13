import unittest
from uuid import uuid4
from collector.local_execution_journal import (
    validate_request, validate_transition, validate_event, LocalExecutionJournalConflict,
)
class LocalExecutionJournalValidationTests(unittest.TestCase):
    def request(self):
        return {"execution_id":str(uuid4()),"idempotency_key":"paper-local-key-0001",
          "cluster":"localnet","payer":"P"*44,"mint":"M"*44,"quote_mint":"Q"*44,
          "leg":"buy","input_amount_raw":"1000","minimum_output_raw":"900",
          "unsigned_transaction_sha256":"a"*64,"request_evidence":{"decision_digest":"b"*64}}
    def test_accepts_localnet_only_request(self):
        self.assertEqual(validate_request(self.request())["cluster"],"localnet")
    def test_rejects_devnet_and_mainnet_origins(self):
        for cluster in ("devnet","mainnet"):
            req=self.request(); req["cluster"]=cluster
            with self.assertRaisesRegex(ValueError,"cluster_must_be_localnet"): validate_request(req)
    def test_rejects_sensitive_evidence(self):
        req=self.request(); req["request_evidence"]={"private_key":"never"}
        with self.assertRaisesRegex(ValueError,"sensitive_request_evidence"): validate_request(req)
    def test_transition_graph_blocks_rebroadcast_after_ambiguous_attempt(self):
        validate_transition("simulated","broadcast_attempted")
        validate_transition("broadcast_attempted","unknown")
        with self.assertRaisesRegex(ValueError,"transition_not_allowed"):
            validate_transition("unknown","broadcast_attempted")
    def test_only_finalized_or_unknown_can_be_reconciled(self):
        validate_transition("finalized","reconciled")
        validate_transition("unknown","reconciled")
        with self.assertRaisesRegex(ValueError,"transition_not_allowed"):
            validate_transition("simulated","reconciled")
    def test_rejects_bad_hash_and_amount(self):
        req=self.request(); req["unsigned_transaction_sha256"]="not-a-hash"
        with self.assertRaisesRegex(ValueError,"unsigned_hash_invalid"): validate_request(req)
        req=self.request(); req["input_amount_raw"]=True
        with self.assertRaisesRegex(ValueError,"input_amount_raw_invalid"): validate_request(req)
    def test_event_idempotency_identity_is_payload_based(self):
        validate_event("broadcast_attempted","localnet",{"attempt":1})
        with self.assertRaisesRegex(ValueError,"event_type_invalid"):
            validate_event("delete","localnet",{})

    def test_accepts_stateful_round_trip_reconciliation_event(self):
        validate_event("stateful_round_trip_reconciled", "localnet", {
            "stateful_execution": True,
            "stateful_execution_mode": "sequential_fork",
            "stateful_cluster": "localnet",
            "stateful_session_id": "c" * 64,
            "stateful_context_sha256": "d" * 64,
            "stateful_trace_sha256": "e" * 64,
            "state_transition_count": 2,
            "state_continuity_verified": True,
            "stateful_trace": {"transitions": [{"index": 0}, {"index": 1}]},
        })
