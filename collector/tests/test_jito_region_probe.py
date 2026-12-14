import json
import unittest

from collector.jito_region_probe import (
    load_jito_region_probe_config,
    parse_jito_region_endpoints,
    probe_jito_regions,
)


REGIONS = (
    "https://ny.mainnet.block-engine.jito.wtf/api/v1/getTipAccounts",
    "https://frankfurt.mainnet.block-engine.jito.wtf/api/v1/getTipAccounts",
)
TIP_ACCOUNT = "96gYZGLnJYVFmbjzopPSU6QiEV5fGqZNyN9nmNhvrZU5"


class FakeContent:
    def __init__(self, raw):
        self.raw = raw

    async def read(self, limit):
        return self.raw[:limit]


class FakeResponse:
    def __init__(self, status=200, payload=None):
        self.status = status
        self.content = FakeContent(json.dumps(payload or {
            "jsonrpc": "2.0", "id": 1, "result": [TIP_ACCOUNT],
        }).encode())

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False


class FakeSession:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def post(self, endpoint, **kwargs):
        self.calls.append((endpoint, kwargs))
        return self.responses.pop(0)


class JitoRegionProbeTests(unittest.IsolatedAsyncioTestCase):
    def test_endpoint_validation_is_strict(self):
        self.assertEqual(parse_jito_region_endpoints(",".join(REGIONS)), REGIONS)
        for raw in (
            "http://ny.mainnet.block-engine.jito.wtf/api/v1/getTipAccounts",
            "https://evil.example/api/v1/getTipAccounts",
            "https://ny.mainnet.block-engine.jito.wtf/sendBundle",
            REGIONS[0] + "?api-key=secret",
            "https://ny.mainnet.block-engine.jito.wtf:8443/api/v1/getTipAccounts",
            ",".join((REGIONS[0], REGIONS[0])),
        ):
            with self.subTest(raw=raw):
                with self.assertRaises(ValueError):
                    parse_jito_region_endpoints(raw)

    def test_probe_is_disabled_without_changing_existing_runtime(self):
        self.assertEqual(
            load_jito_region_probe_config({}),
            (False, (), 60.0, 1.5),
        )
        with self.assertRaisesRegex(RuntimeError, "endpoints_required"):
            load_jito_region_probe_config({
                "JITO_REGION_PROBE_ENABLED": "true",
            })

    def test_enabled_config_accepts_only_bounded_probe_settings(self):
        enabled, endpoints, interval, timeout = load_jito_region_probe_config({
            "JITO_REGION_PROBE_ENABLED": "true",
            "JITO_BLOCK_ENGINE_URLS": ",".join(REGIONS),
            "JITO_REGION_PROBE_INTERVAL_SECONDS": "45",
            "JITO_REGION_PROBE_TIMEOUT_SECONDS": "1.25",
        })
        self.assertTrue(enabled)
        self.assertEqual(endpoints, REGIONS)
        self.assertEqual(interval, 45.0)
        self.assertEqual(timeout, 1.25)
        with self.assertRaisesRegex(RuntimeError, "interval_out_of_range"):
            load_jito_region_probe_config({
                "JITO_REGION_PROBE_ENABLED": "true",
                "JITO_BLOCK_ENGINE_URLS": ",".join(REGIONS),
                "JITO_REGION_PROBE_INTERVAL_SECONDS": "1",
            })

    async def test_probes_regions_and_sorts_successful_rtts_first(self):
        session = FakeSession([
            FakeResponse(status=503),
            FakeResponse(),
        ])
        result = await probe_jito_regions(session, REGIONS, timeout_seconds=1.0)
        self.assertEqual(len(result), 2)
        self.assertTrue(result[0]["ok"])
        self.assertEqual(result[0]["endpoint"], REGIONS[1])
        self.assertEqual(result[0]["tip_accounts_count"], 1)
        self.assertFalse(result[1]["ok"])
        self.assertEqual(result[1]["error"], "http_503")
        self.assertEqual(len(session.calls), 2)
        self.assertEqual(session.calls[0][1]["json"]["method"], "getTipAccounts")
        self.assertFalse(session.calls[0][1]["allow_redirects"])

    async def test_invalid_tip_account_response_fails_closed(self):
        session = FakeSession([FakeResponse(payload={
            "jsonrpc": "2.0", "id": 1, "result": ["not-a-solana-address"],
        })])
        result = await probe_jito_regions(session, (REGIONS[0],))
        self.assertFalse(result[0]["ok"])
        self.assertEqual(result[0]["error"], "response_shape_invalid")
        self.assertIsNone(result[0]["latency_ms"])

    async def test_invalid_probe_timeout_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "timeout_invalid"):
            await probe_jito_regions(FakeSession([]), (REGIONS[0],), timeout_seconds=0.01)


if __name__ == "__main__":
    unittest.main()
