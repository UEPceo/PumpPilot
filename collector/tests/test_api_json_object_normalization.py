import unittest

from collector.api import _json_object


class JsonObjectNormalizationTests(unittest.TestCase):
    def test_decodes_json_object_string(self):
        self.assertEqual(_json_object('{"signature_fee_lamports": "5000"}'),
                         {"signature_fee_lamports": "5000"})

    def test_preserves_mapping(self):
        value = {"priority_fee_estimate_lamports": "1000"}
        self.assertIs(_json_object(value), value)

    def test_non_object_json_is_not_expanded_as_mapping(self):
        self.assertEqual(_json_object('"legacy-fee-string"'), {})

    def test_invalid_json_is_not_expanded_as_mapping(self):
        self.assertEqual(_json_object("not-json"), {})

    def test_null_is_empty_mapping(self):
        self.assertEqual(_json_object(None), {})


if __name__ == "__main__":
    unittest.main()

    def test_fee_object_requires_all_nonnegative_integer_components(self):
        from collector.api import _network_fee_object_complete
        self.assertTrue(_network_fee_object_complete({
            "signature_fee_lamports": 5000,
            "priority_fee_lamports": "1000",
            "rent_fee_lamports": 0,
        }))
        self.assertFalse(_network_fee_object_complete({"signature_fee_lamports": 5000}))
        self.assertFalse(_network_fee_object_complete({
            "signature_fee_lamports": 5000,
            "priority_fee_lamports": -1,
            "rent_fee_lamports": 0,
        }))
        self.assertFalse(_network_fee_object_complete({
            "signature_fee_lamports": True,
            "priority_fee_lamports": 0,
            "rent_fee_lamports": 0,
        }))
        self.assertFalse(_network_fee_object_complete("not-json"))
