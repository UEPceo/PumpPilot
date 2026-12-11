"""The VPS diagnostic script reports config presence only, never values.

The Alchemy provider-C keys must appear only in the presence loop (bare
names, no expansion), and the monthly CU query must read the persistent
usage table. A failed metric must not abort the rest: each query already
runs inside its own try/except in the script.
"""
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "paper-runtime-vps-diagnostic.sh"

C_KEYS = (
    "SOLANA_PROVIDER_C_ID",
    "SOLANA_PROVIDER_C_HTTP",
    "SOLANA_PROVIDER_C_MONTHLY_CU_BUDGET",
)


class DiagnosticScriptTests(unittest.TestCase):
    def test_tiebreaker_keys_appear_only_in_the_presence_loop(self):
        text = SCRIPT.read_text(encoding="utf-8")
        for key in C_KEYS:
            # Exactly once: the bare name in the `for key in ...` list.
            self.assertEqual(text.count(key), 1, key)
            # Never expanded: no ${KEY} and no $KEY anywhere in the script.
            self.assertNotIn("${" + key + "}", text)
            self.assertNotIn("$" + key, text)

    def test_tiebreaker_cu_monthly_query_present(self):
        text = SCRIPT.read_text(encoding="utf-8")
        self.assertIn("tiebreaker_cu_monthly", text)
        self.assertIn("collector_tiebreaker_cu_usage", text)
        self.assertIn("date_trunc('month', now())", text)


if __name__ == "__main__":
    unittest.main()
