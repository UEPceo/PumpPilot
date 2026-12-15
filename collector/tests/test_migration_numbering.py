"""Guard against new duplicate numeric prefixes in collector migrations.

The migration runner (``collector/migrate.py``) records the *full file
name* in ``schema_migrations.version`` and applies pending files in
lexicographic order. Two files may therefore share a numeric prefix
without breaking the runner, but the prefix then stops identifying a
unique migration and the apply order of the pair is decided by the rest
of the file name. Five such pairs already exist and are allowlisted
below with their exact file names.

Do NOT "fix" an allowlisted pair by renaming a file: the renamed file
would no longer match its ``schema_migrations`` row, so the runner
would treat it as pending and re-apply its DDL, which is not guaranteed
idempotent. See ``docs/MIGRATION_NUMBERING.md``.

This test fails when:

- a new duplicate numeric prefix appears outside the allowlist,
- an allowlisted pair changes (file renamed, removed, or a third file
  joins the prefix), so the allowlist cannot silently rot, or
- a migration file does not follow the ``NNN_description.sql`` shape the
  lexicographic runner ordering relies on.
"""

import re
import unittest
from collections import defaultdict
from pathlib import Path


MIGRATIONS_DIR = Path(__file__).resolve().parents[1] / "migrations"

# Exact historical duplicate pairs. Keys are the shared numeric prefix;
# values are the complete set of file names carrying it. Never rename
# these files (see module docstring); only shrink this mapping if a pair
# is retired through a deliberate, reviewed schema_migrations migration.
ALLOWED_DUPLICATE_PREFIXES = {
    "011": frozenset(
        {
            "011_paper_edge_outcomes.sql",
            "011_paper_internal_request_nonces.sql",
        }
    ),
    "047": frozenset(
        {
            "047_pump_quote_poll_state.sql",
            "047_retry_exhaustion_reason.sql",
        }
    ),
    "067": frozenset(
        {
            "067_live_execution_journal.sql",
            "067_market_snapshot_ohlcv_lookup_index.sql",
        }
    ),
    "076": frozenset(
        {
            "076_paper_exit_engine_state.sql",
            "076_pump_trade_events.sql",
        }
    ),
    "080": frozenset(
        {
            "080_jito_tip_floor_observations.sql",
            "080_pump_trade_event_confirmed_feed_index.sql",
        }
    ),
}

# Three digits keep lexicographic order equal to numeric order for the
# runner's sorted() glob. Widening the prefix is a deliberate scheme
# change, not something to slip in with a single migration.
MIGRATION_NAME_PATTERN = re.compile(r"^(\d{3})_[a-z0-9_]+\.sql$")


def duplicate_prefixes(file_names):
    """Return {prefix: frozenset(names)} for prefixes used more than once."""
    by_prefix = defaultdict(set)
    for name in file_names:
        match = MIGRATION_NAME_PATTERN.match(name)
        if match:
            by_prefix[match.group(1)].add(name)
    return {
        prefix: frozenset(names)
        for prefix, names in by_prefix.items()
        if len(names) > 1
    }


class MigrationNumberingTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.file_names = sorted(
            path.name for path in MIGRATIONS_DIR.glob("*.sql")
        )

    def test_migrations_directory_is_not_empty(self):
        self.assertTrue(
            self.file_names,
            f"no .sql migrations found in {MIGRATIONS_DIR}",
        )

    def test_every_migration_name_matches_runner_convention(self):
        malformed = [
            name
            for name in self.file_names
            if not MIGRATION_NAME_PATTERN.match(name)
        ]
        self.assertEqual(
            malformed,
            [],
            "migration files must be named NNN_description.sql "
            "(three-digit prefix, lowercase snake_case) so the runner's "
            "lexicographic order stays numeric: " + ", ".join(malformed),
        )

    def test_duplicate_prefixes_match_exact_allowlist(self):
        actual = duplicate_prefixes(self.file_names)
        self.assertEqual(
            actual,
            ALLOWED_DUPLICATE_PREFIXES,
            "duplicate migration prefixes differ from the allowlist. "
            "A new migration must take the next free numeric prefix; "
            "never reuse a prefix and never rename an applied migration "
            "(the runner keys schema_migrations by full file name, so a "
            "rename re-applies its DDL). If an allowlisted pair was "
            "deliberately retired, update ALLOWED_DUPLICATE_PREFIXES in "
            "the same change. See docs/MIGRATION_NUMBERING.md.",
        )

    def test_allowlisted_files_still_exist(self):
        present = set(self.file_names)
        missing = sorted(
            name
            for names in ALLOWED_DUPLICATE_PREFIXES.values()
            for name in names
            if name not in present
        )
        self.assertEqual(
            missing,
            [],
            "allowlisted migration files are missing (renamed or "
            "deleted?): " + ", ".join(missing),
        )


class DuplicatePrefixDetectionTests(unittest.TestCase):
    """The detector itself, on synthetic names independent of the tree."""

    def test_unique_prefixes_are_not_duplicates(self):
        self.assertEqual(
            duplicate_prefixes(["001_a.sql", "002_b.sql", "003_c.sql"]),
            {},
        )

    def test_new_duplicate_prefix_is_detected(self):
        self.assertEqual(
            duplicate_prefixes(["083_a.sql", "083_b.sql", "084_c.sql"]),
            {"083": frozenset({"083_a.sql", "083_b.sql"})},
        )

    def test_third_file_joining_a_prefix_is_detected(self):
        names = [
            "011_paper_edge_outcomes.sql",
            "011_paper_internal_request_nonces.sql",
            "011_something_new.sql",
        ]
        self.assertNotEqual(
            duplicate_prefixes(names), ALLOWED_DUPLICATE_PREFIXES
        )


if __name__ == "__main__":
    unittest.main()
