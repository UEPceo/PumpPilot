"""OHLCV envelope missing-reason truthfulness (2027-01-02).

The reason string is diagnostic metadata in the strategy-evidence
envelope; no gate reads it. Before this change an empty candle set
fell into the provenance bucket (empty provider set -> consistent
False), so a pair the GeckoTerminal poller never covered reported
"mixed_or_missing_candle_provider_provenance". Production census
2027-01-02: 299/300 sampled mints with that reason had zero rows in
collector_ohlcv_candles; 127/142 sampled "stale" mints had >=35.
"""
import unittest

from collector.api import _ohlcv_missing_reason


class OhlcvMissingReasonTests(unittest.TestCase):
    def test_zero_candles_names_never_produced(self):
        self.assertEqual(
            _ohlcv_missing_reason(
                candle_count=0, provider_consistent=False,
                fetches_fresh=False, history_complete=False),
            "no_candles_for_pair")

    def test_mixed_provenance_kept_when_candles_exist(self):
        self.assertEqual(
            _ohlcv_missing_reason(
                candle_count=40, provider_consistent=False,
                fetches_fresh=True, history_complete=False),
            "mixed_or_missing_candle_provider_provenance")

    def test_stale_kept_for_consistent_but_old_fetches(self):
        self.assertEqual(
            _ohlcv_missing_reason(
                candle_count=40, provider_consistent=True,
                fetches_fresh=False, history_complete=False),
            "stale_candle_provider_provenance")

    def test_insufficient_or_gapped_kept(self):
        self.assertEqual(
            _ohlcv_missing_reason(
                candle_count=20, provider_consistent=True,
                fetches_fresh=True, history_complete=False),
            "insufficient_or_gapped_closed_candles")

    def test_complete_history_has_no_reason(self):
        self.assertIsNone(
            _ohlcv_missing_reason(
                candle_count=40, provider_consistent=True,
                fetches_fresh=True, history_complete=True))


if __name__ == "__main__":
    unittest.main()
