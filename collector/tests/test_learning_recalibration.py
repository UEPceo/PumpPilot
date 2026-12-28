"""Unit tests for the learning-recalibration record validation.

The recalibration log (migration 163) is only as trustworthy as
its intake: the API must accept exactly the daemon's
`RecalibrationReport::to_json` shape and reject everything else
whole. These tests pin that shape without a database; the
integration tests cover persistence and the read surface.
"""
import copy
import unittest

from collector.api import _validate_learning_recalibration_body

DIGEST = "a" * 64


def _assessment(bucket=True):
    item = {
        "action": "AllowValidated",
        "sample_count": 40,
        "mean_net_return": 0.02,
        "lower_confidence_bound": 0.011,
        "risk_multiplier": 1.0,
        "reason": "positive_lower_bound_net_edge",
        "regime": 2,
    }
    if bucket:
        item["setup"] = 17
        item["learner_edge"] = 0.011
    return item


def _body():
    return {
        "account_id": "00000000-0000-0000-0000-000000000001",
        "outcome_count": 40,
        "trigger_interval": 5,
        "previous_outcome_count": 35,
        "inputs_digest": DIGEST,
        "computed_at_ms": 1_767_000_000_000,
        "report": {
            "version": 1,
            "outcome_count": 40,
            "bootstrap_outcome_count": 3,
            "last_closed_at_ms": 1_766_999_000_000,
            "computed_at_ms": 1_767_000_000_000,
            "buckets": [_assessment(bucket=True)],
            "regimes": [_assessment(bucket=False)],
            "walk_forward": {
                "status": "reported",
                "graduation_passed": False,
                "graduation_failures": ["oos_sample_below_minimum"],
                "eligible_closed_trades": 40,
                "oos_selected_closed_trades": 0,
                "oos_start_at_ms": None,
            },
        },
    }


class LearningRecalibrationValidationTests(unittest.TestCase):
    def test_valid_body_passes(self):
        body = _body()
        self.assertIs(_validate_learning_recalibration_body(body), body)

    def test_empty_learning_state_is_valid(self):
        body = _body()
        body["report"]["buckets"] = []
        body["report"]["regimes"] = []
        body["report"]["walk_forward"]["status"] = "insufficient_data"
        _validate_learning_recalibration_body(body)

    def test_envelope_report_count_mismatch_rejected(self):
        body = _body()
        body["report"]["outcome_count"] = 41
        with self.assertRaises(ValueError):
            _validate_learning_recalibration_body(body)

    def test_previous_count_must_precede_outcome_count(self):
        body = _body()
        body["previous_outcome_count"] = 40
        with self.assertRaises(ValueError):
            _validate_learning_recalibration_body(body)

    def test_digest_must_be_sha256_hex(self):
        for bad in ("xyz", "A" * 64, "a" * 63, 42):
            body = _body()
            body["inputs_digest"] = bad
            with self.assertRaises(ValueError, msg=f"digest {bad!r} accepted"):
                _validate_learning_recalibration_body(body)

    def test_unknown_or_missing_fields_rejected(self):
        body = _body()
        body["extra"] = 1
        with self.assertRaises(ValueError):
            _validate_learning_recalibration_body(body)
        body = _body()
        del body["report"]["walk_forward"]
        with self.assertRaises(ValueError):
            _validate_learning_recalibration_body(body)

    def test_non_finite_and_bool_numbers_rejected(self):
        for bad in (float("nan"), float("inf"), True):
            body = _body()
            body["report"]["buckets"][0]["mean_net_return"] = bad
            with self.assertRaises(ValueError, msg=f"value {bad!r} accepted"):
                _validate_learning_recalibration_body(body)

    def test_learner_edge_bounds(self):
        body = _body()
        body["report"]["buckets"][0]["learner_edge"] = 1.5
        with self.assertRaises(ValueError):
            _validate_learning_recalibration_body(body)
        body = _body()
        body["report"]["buckets"][0]["learner_edge"] = 0.0
        with self.assertRaises(ValueError):
            _validate_learning_recalibration_body(body)
        body = _body()
        body["report"]["buckets"][0]["learner_edge"] = None
        body["report"]["buckets"][0]["action"] = "Block"
        _validate_learning_recalibration_body(body)

    def test_bootstrap_count_cannot_exceed_total(self):
        body = _body()
        body["report"]["bootstrap_outcome_count"] = 41
        with self.assertRaises(ValueError):
            _validate_learning_recalibration_body(body)

    def test_unknown_action_rejected(self):
        body = copy.deepcopy(_body())
        body["report"]["regimes"][0]["action"] = "AllowEverything"
        with self.assertRaises(ValueError):
            _validate_learning_recalibration_body(body)


if __name__ == "__main__":
    unittest.main()
