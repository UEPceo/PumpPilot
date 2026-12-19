import unittest
from datetime import datetime, timezone
from unittest.mock import patch

from collector.paper_account_unpause import _provider_quorum_healthy, decide_unpause


def _kwargs(**overrides):
    values = {
        "account_mode": "research",
        "paused": True,
        "entries_frozen": True,
        "entry_freeze_cause": "integrity",
        "live_mode": "disabled",
        "reason": "owner requested paper restart",
        "providers_healthy": True,
    }
    values.update(overrides)
    return values


class PaperUnpauseDecisionTests(unittest.TestCase):
    def test_integrity_pause_on_a_research_account_can_be_cleared(self):
        self.assertEqual(decide_unpause(**_kwargs()), "unpause")

    def test_already_clear_account_is_not_audited_again(self):
        self.assertEqual(
            decide_unpause(**_kwargs(paused=False, entries_frozen=False, entry_freeze_cause=None)),
            "already_clear",
        )

    def test_already_clear_account_needs_no_healthy_providers(self):
        self.assertEqual(
            decide_unpause(**_kwargs(
                paused=False, entries_frozen=False, entry_freeze_cause=None,
                providers_healthy=False,
            )),
            "already_clear",
        )

    def test_unpause_is_refused_while_the_provider_quorum_is_unhealthy(self):
        with self.assertRaisesRegex(ValueError, "unpause_provider_quorum_unhealthy"):
            decide_unpause(**_kwargs(providers_healthy=False))

    def test_risk_limit_and_stale_freeze_are_not_this_command(self):
        with self.assertRaisesRegex(ValueError, "risk_limit_freeze_requires_separate_review"):
            decide_unpause(**_kwargs(entry_freeze_cause="risk_limit"))
        with self.assertRaisesRegex(ValueError, "stale_freeze_clears_without_operator_unpause"):
            decide_unpause(**_kwargs(paused=False, entry_freeze_cause="stale_or_missing_inputs"))

    def test_live_or_armed_account_is_refused(self):
        for mode in ("armed", "observe_only", None):
            with self.assertRaisesRegex(ValueError, "live_control_must_be_disabled"):
                decide_unpause(**_kwargs(live_mode=mode))

    def test_non_paper_mode_and_empty_reason_are_refused(self):
        with self.assertRaisesRegex(ValueError, "paper_account_mode_required"):
            decide_unpause(**_kwargs(account_mode="live"))
        with self.assertRaisesRegex(ValueError, "unpause_reason_required"):
            decide_unpause(**_kwargs(reason="short"))



class _FeedConnection:
    def __init__(self, rows):
        self.rows = rows
        self.query = None
        self.provider_ids = None

    async def fetch(self, query, provider_ids):
        self.query = query
        self.provider_ids = provider_ids
        return self.rows


class PaperUnpauseProviderPreflightTests(unittest.IsolatedAsyncioTestCase):
    def _feed(self, provider_id):
        return {
            "provider_id": provider_id,
            "connected": True,
            "integrity_blocked": False,
            "last_heartbeat_at": datetime.now(timezone.utc),
            "last_slot": 1000,
        }

    async def test_preflight_queries_only_the_configured_pair(self):
        env = {
            "SOLANA_PROVIDER_A_ID": "publicnode",
            "SOLANA_PROVIDER_B_ID": "solana-public",
        }
        conn = _FeedConnection([
            self._feed("publicnode"),
            self._feed("solana-public"),
        ])
        with patch.dict("os.environ", env, clear=False):
            self.assertTrue(await _provider_quorum_healthy(conn))
        self.assertIn("provider_id=ANY($1::text[])", conn.query)
        self.assertEqual(conn.provider_ids, ["publicnode", "solana-public"])

    async def test_missing_or_extra_configured_feed_fails_closed(self):
        with patch.dict("os.environ", {}, clear=True):
            self.assertFalse(await _provider_quorum_healthy(_FeedConnection([])))
        env = {
            "SOLANA_PROVIDER_A_ID": "publicnode",
            "SOLANA_PROVIDER_B_ID": "solana-public",
        }
        conn = _FeedConnection([
            self._feed("publicnode"),
            self._feed("solana-public"),
            self._feed("retired-chainstack"),
        ])
        with patch.dict("os.environ", env, clear=False):
            self.assertFalse(await _provider_quorum_healthy(conn))

if __name__ == "__main__":
    unittest.main()
