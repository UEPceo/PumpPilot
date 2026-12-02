import unittest

from collector.backfill import parse_signature_page, reached_provider_history_end


class HistoricalBackfillTests(unittest.TestCase):
    def test_parses_valid_signature_page(self):
        page = [{"signature": "sig-a", "slot": 100}, {"signature": "sig-b", "slot": 99}]
        self.assertEqual(parse_signature_page(page), page)

    def test_rejects_malformed_and_duplicate_signature_records(self):
        with self.assertRaises(RuntimeError):
            parse_signature_page([{"signature": "", "slot": 10}])
        with self.assertRaises(RuntimeError):
            parse_signature_page([{"signature": "sig", "slot": -1}])
        with self.assertRaises(RuntimeError):
            parse_signature_page([{"signature": "sig", "slot": 10}, {"signature": "sig", "slot": 9}])
        with self.assertRaises(RuntimeError):
            parse_signature_page({"signature": "not-an-array"})

    def test_distinguishes_page_limit_from_provider_history_end(self):
        self.assertFalse(reached_provider_history_end(1000, 1000))
        self.assertFalse(reached_provider_history_end(300, 300))
        self.assertFalse(reached_provider_history_end(299, 300))
        self.assertTrue(reached_provider_history_end(0, 1000))


if __name__ == "__main__":
    unittest.main()
