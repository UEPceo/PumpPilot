import unittest
from uuid import uuid4

from collector.devnet_orca_journal import (
    validate_event,
    validate_execution_request,
    validate_status_transition,
)


class DevnetOrcaJournalValidationTests(unittest.TestCase):
    def _request(self):
        return {
            "execution_id": str(uuid4()),
            "idempotency_key": "devnet-orca-test-key-0001",
            "cluster": "devnet",
            "wallet": "W" * 44,
            "pool": "P" * 44,
            "input_mint": "I" * 44,
            "output_mint": "O" * 44,
            "input_amount_raw": "1000000",
            "minimum_output_raw": "900000",
            "request_evidence": {"planner": "orca", "signature_verification": False},
        }

    def test_accepts_devnet_only_exact_integer_request(self):
        request = self._request()
        self.assertIs(validate_execution_request(request), request)

    def test_rejects_mainnet_and_boolean_amount(self):
        request = self._request()
        request["cluster"] = "mainnet-beta"
        with self.assertRaisesRegex(ValueError, "cluster_must_be_devnet"):
            validate_execution_request(request)
        request = self._request()
        request["input_amount_raw"] = True
        with self.assertRaisesRegex(ValueError, "input_amount_raw_invalid"):
            validate_execution_request(request)

    def test_rejects_sensitive_or_oversized_evidence(self):
        request = self._request()
        request["request_evidence"] = {"private_key": "never"}
        with self.assertRaisesRegex(ValueError, "sensitive_request_evidence"):
            validate_execution_request(request)

    def test_enforces_linear_fail_closed_execution_transitions(self):
        validate_status_transition("planned", "signed")
        validate_status_transition("signed", "simulated")
        validate_status_transition("simulated", "broadcast")
        validate_status_transition("broadcast", "finalized")
        validate_status_transition("finalized", "reconciled")
        with self.assertRaisesRegex(ValueError, "status_transition_not_allowed"):
            validate_status_transition("planned", "broadcast")
        with self.assertRaisesRegex(ValueError, "status_transition_not_allowed"):
            validate_status_transition("reconciled", "broadcast")
        with self.assertRaisesRegex(ValueError, "status_transition_not_allowed"):
            validate_status_transition("unknown", "reconciled")
        with self.assertRaisesRegex(ValueError, "status_transition_not_allowed"):
            validate_status_transition("unknown", "broadcast")

    def test_rejects_unknown_events_and_sensitive_payloads(self):
        validate_event("provider_finalized", "rpc-a", {"slot": 100})
        with self.assertRaisesRegex(ValueError, "event_type_not_allowed"):
            validate_event("arbitrary", "rpc-a", {})
        with self.assertRaisesRegex(ValueError, "sensitive_event_payload"):
            validate_event("turnkey_signed", "local", {"secret_key": "never"})


if __name__ == "__main__":
    unittest.main()
