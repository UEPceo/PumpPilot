import unittest

from collector.decode_config import load_decode_throughput_config


class DecodeThroughputConfigTests(unittest.TestCase):
    def test_defaults_preserve_deployed_values(self):
        config = load_decode_throughput_config({})
        self.assertEqual(config.max_http_concurrency, 2)
        self.assertEqual(config.max_pending_decode, 200)
        self.assertEqual(config.decode_queue_freshness_max_age_seconds, 120)
        self.assertEqual(config.decode_queue_fresh_per_oldest, 4)

    def test_blank_values_use_defaults(self):
        config = load_decode_throughput_config(
            {"COLLECTOR_MAX_HTTP_CONCURRENCY": "  "}
        )
        self.assertEqual(config.max_http_concurrency, 2)

    def test_premium_guide_values_fit_inside_ranges(self):
        # UltraFast guide assumed premium RPC: concurrency 12, queue 800,
        # freshness 30 s. They must be expressible as an explicit operator
        # choice, even though they are not the defaults.
        config = load_decode_throughput_config({
            "COLLECTOR_MAX_HTTP_CONCURRENCY": "12",
            "COLLECTOR_MAX_PENDING_DECODE": "800",
            "COLLECTOR_DECODE_QUEUE_FRESHNESS_MAX_AGE_SECONDS": "30",
        })
        self.assertEqual(config.max_http_concurrency, 12)
        self.assertEqual(config.max_pending_decode, 800)
        self.assertEqual(config.decode_queue_freshness_max_age_seconds, 30)

    def test_out_of_range_values_fail_closed_instead_of_clamping(self):
        for env in (
            {"COLLECTOR_MAX_HTTP_CONCURRENCY": "0"},
            {"COLLECTOR_MAX_HTTP_CONCURRENCY": "33"},
            {"COLLECTOR_MAX_PENDING_DECODE": "0"},
            {"COLLECTOR_MAX_PENDING_DECODE": "10001"},
            # Previously silently clamped to 30 / 900.
            {"COLLECTOR_DECODE_QUEUE_FRESHNESS_MAX_AGE_SECONDS": "10"},
            {"COLLECTOR_DECODE_QUEUE_FRESHNESS_MAX_AGE_SECONDS": "5000"},
            {"COLLECTOR_DECODE_QUEUE_FRESH_PER_OLDEST": "0"},
            {"COLLECTOR_DECODE_QUEUE_FRESH_PER_OLDEST": "17"},
        ):
            with self.subTest(env=env):
                with self.assertRaises(ValueError):
                    load_decode_throughput_config(env)

    def test_non_integer_values_fail_closed(self):
        for env in (
            {"COLLECTOR_MAX_HTTP_CONCURRENCY": "two"},
            {"COLLECTOR_MAX_PENDING_DECODE": "200.5"},
            {"COLLECTOR_DECODE_QUEUE_FRESHNESS_MAX_AGE_SECONDS": "soon"},
            {"COLLECTOR_DECODE_QUEUE_FRESH_PER_OLDEST": "many"},
        ):
            with self.subTest(env=env):
                with self.assertRaises(ValueError):
                    load_decode_throughput_config(env)


if __name__ == "__main__":
    unittest.main()
