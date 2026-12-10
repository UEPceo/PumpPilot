import copy
import unittest

from collector.learner_snapshot import validate_learner_snapshot


def valid_document(cursor=None):
    return {
        "version": 1,
        "last_edge_outcome_id": cursor,
        "net_edge": {
            "version": 1,
            "total_recorded": 2,
            "last_closed_at_ms": 2000,
            "seen_position_ids": ["p-1", "p-2"],
            "buckets": [
                {
                    "regime": 2,
                    "setup": 17,
                    "consecutive_losses": 0,
                    "last_closed_at_ms": 2000,
                    "outcomes": [[1000, 0.02], [2000, 0.01]],
                }
            ],
        },
        "indicator": {
            "version": 1,
            "last_closed_at_ms": 2000,
            "buckets": [
                {
                    "regime": 2,
                    "setup": 17,
                    "weights": [0.01] * 16 + [0.001],
                    "samples": 2,
                    "residual_mse": 0.001,
                    "last_closed_at_ms": 2000,
                    "seen_position_ids": ["p-1", "p-2"],
                }
            ],
        },
    }


def empty_document():
    return {
        "version": 1,
        "last_edge_outcome_id": None,
        "net_edge": {
            "version": 1,
            "total_recorded": 0,
            "last_closed_at_ms": 0,
            "seen_position_ids": [],
            "buckets": [],
        },
        "indicator": {"version": 1, "last_closed_at_ms": 0, "buckets": []},
    }


class LearnerSnapshotValidationTests(unittest.TestCase):
    def test_valid_document_and_empty_document_pass(self):
        validated = validate_learner_snapshot(valid_document(cursor=41))
        self.assertEqual(validated, {
            "version": 1, "last_edge_outcome_id": 41, "recorded_count": 2,
        })
        self.assertEqual(
            validate_learner_snapshot(empty_document())["recorded_count"], 0
        )

    def test_wrong_version_is_rejected(self):
        document = valid_document()
        document["version"] = 2
        with self.assertRaises(ValueError):
            validate_learner_snapshot(document)
        document = valid_document()
        document["net_edge"]["version"] = 2
        with self.assertRaises(ValueError):
            validate_learner_snapshot(document)

    def test_seen_count_must_match_total_recorded(self):
        document = valid_document()
        document["net_edge"]["seen_position_ids"] = ["p-1"]
        with self.assertRaises(ValueError):
            validate_learner_snapshot(document)

    def test_loss_streak_must_match_window_tail(self):
        document = valid_document()
        document["net_edge"]["buckets"][0]["consecutive_losses"] = 1
        with self.assertRaises(ValueError):
            validate_learner_snapshot(document)

    def test_duplicate_bucket_and_out_of_order_outcomes_rejected(self):
        document = valid_document()
        document["net_edge"]["buckets"].append(
            copy.deepcopy(document["net_edge"]["buckets"][0])
        )
        with self.assertRaises(ValueError):
            validate_learner_snapshot(document)
        document = valid_document()
        document["net_edge"]["buckets"][0]["outcomes"] = [[2000, 0.01], [1000, 0.02]]
        with self.assertRaises(ValueError):
            validate_learner_snapshot(document)

    def test_indicator_weight_outside_clamp_is_rejected(self):
        document = valid_document()
        document["indicator"]["buckets"][0]["weights"][0] = 2.5
        with self.assertRaises(ValueError):
            validate_learner_snapshot(document)
        document = valid_document()
        document["indicator"]["buckets"][0]["weights"][16] = 0.5
        with self.assertRaises(ValueError):
            validate_learner_snapshot(document)

    def test_invalid_cursor_and_missing_sections_rejected(self):
        document = valid_document()
        document["last_edge_outcome_id"] = 0
        with self.assertRaises(ValueError):
            validate_learner_snapshot(document)
        document = valid_document()
        del document["indicator"]
        with self.assertRaises(ValueError):
            validate_learner_snapshot(document)
        with self.assertRaises(ValueError):
            validate_learner_snapshot("not a document")


if __name__ == "__main__":
    unittest.main()
