"""Every chargeable RPC method must pass the usage-meter CHECKs.

Production 2026-12-18: slot-coverage fallback charged method='getBlock'
into collector_holder_provider_usage, whose CHECK (migration 113) did
not admit it, so every fallback charge raised CheckViolationError and
the fallback witness never fired. The same class bit the census in
migration 113. This static guard parses the final CHECK definition of
each usage table from the migration chain and asserts it covers every
method the code can charge, so the next new method fails in CI instead
of production.
"""

import ast
import re
import unittest
from pathlib import Path


COLLECTOR_DIR = Path(__file__).resolve().parents[1]
MIGRATIONS_DIR = COLLECTOR_DIR / "migrations"


def literal_assignment(module_name, name):
    """Evaluate a module-level literal dict without importing the module
    (collector modules pull aiohttp/asyncpg at import time)."""
    tree = ast.parse((COLLECTOR_DIR / module_name).read_text(encoding="utf-8"))
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(
            isinstance(target, ast.Name) and target.id == name
            for target in node.targets
        ):
            return ast.literal_eval(node.value)
    raise AssertionError(f"{name} not found in {module_name}")


HOLDER_METHOD_COSTS = literal_assignment("holder_samples.py", "HOLDER_METHOD_COSTS")
HOLDER_CENSUS_COSTS = literal_assignment("holder_samples.py", "HOLDER_CENSUS_COSTS")
FALLBACK_GETBLOCK_COSTS = literal_assignment(
    "slot_coverage.py", "FALLBACK_GETBLOCK_COSTS"
)

CONSTRAINT_PATTERN = re.compile(
    r"ADD CONSTRAINT\s+(?P<name>\w+_method)\s+CHECK\s*\(\s*method\s+IN\s*"
    r"\((?P<methods>[^)]*)\)",
    re.IGNORECASE,
)
METHOD_LITERAL = re.compile(r"'([^']+)'")


def final_method_checks():
    """Last CHECK definition per constraint, migrations in runner order."""
    checks = {}
    for path in sorted(MIGRATIONS_DIR.glob("*.sql")):
        text = path.read_text(encoding="utf-8")
        for match in CONSTRAINT_PATTERN.finditer(text):
            checks[match.group("name")] = set(
                METHOD_LITERAL.findall(match.group("methods"))
            )
    return checks


def chargeable_holder_methods():
    methods = set()
    for costs in (HOLDER_METHOD_COSTS, HOLDER_CENSUS_COSTS):
        for per_kind in costs.values():
            methods.update(per_kind)
    if FALLBACK_GETBLOCK_COSTS:
        methods.add("getBlock")
    return methods


class UsageMethodCheckTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.checks = final_method_checks()

    def test_holder_usage_check_covers_chargeable_methods(self):
        allowed = self.checks.get("collector_holder_provider_usage_method")
        self.assertIsNotNone(allowed, "holder usage method CHECK not found")
        missing = chargeable_holder_methods() - allowed
        self.assertEqual(
            missing,
            set(),
            "methods charged into collector_holder_provider_usage but "
            "rejected by its CHECK (add a widening migration): "
            + ", ".join(sorted(missing)),
        )

    def test_tiebreaker_usage_check_covers_chargeable_methods(self):
        allowed = self.checks.get("collector_tiebreaker_cu_usage_method")
        self.assertIsNotNone(allowed, "tiebreaker usage method CHECK missing")
        # Alchemy charges mirror into the shared tiebreaker meter, which
        # additionally records the decode/witness methods.
        expected = chargeable_holder_methods() | {"getTransaction", "getSlot"}
        missing = expected - allowed
        self.assertEqual(
            missing,
            set(),
            "methods charged into collector_tiebreaker_cu_usage but "
            "rejected by its CHECK (add a widening migration): "
            + ", ".join(sorted(missing)),
        )


if __name__ == "__main__":
    unittest.main()
