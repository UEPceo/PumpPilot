# Collector migration numbering

How `collector/migrations/*.sql` files are named, applied, and guarded.

## Runner semantics (`collector/migrate.py`)

- Pending migrations are the `*.sql` files in `collector/migrations/`,
  applied in **lexicographic file-name order** (`sorted(root.glob("*.sql"))`)
  under a PostgreSQL advisory lock.
- Each applied migration is recorded in `schema_migrations` keyed by its
  **full file name** (`version TEXT PRIMARY KEY`, e.g.
  `076_pump_trade_events.sql`), not by its numeric prefix. A file whose
  name already appears there is skipped.
- Ordinary migrations run in a transaction together with their
  `schema_migrations` insert. The `CREATE INDEX CONCURRENTLY` migrations
  listed in `CONCURRENT_INDEX_MIGRATIONS` are the exception and are keyed
  by full file name there too.

Because identity is the full name, the numeric prefix is only an
ordering hint. That is why the tree can contain duplicate prefixes
without breaking the runner — and also why renaming is dangerous (next
section).

## Duplicate prefixes: allowlisted, never renamed

Five numeric prefixes are shared by two files each:

| Prefix | Files |
| --- | --- |
| `011` | `011_paper_edge_outcomes.sql`, `011_paper_internal_request_nonces.sql` |
| `047` | `047_pump_quote_poll_state.sql`, `047_retry_exhaustion_reason.sql` |
| `067` | `067_live_execution_journal.sql`, `067_market_snapshot_ohlcv_lookup_index.sql` |
| `076` | `076_paper_exit_engine_state.sql`, `076_pump_trade_events.sql` |
| `080` | `080_jito_tip_floor_observations.sql`, `080_pump_trade_event_confirmed_feed_index.sql` |

Within a pair, apply order is decided by the remainder of the file name.
These pairs are historical and already applied wherever the schema is
deployed.

**Do not rename an applied migration to "fix" a duplicate prefix.** The
renamed file would not match its `schema_migrations` row, so the runner
would treat it as pending and re-apply its DDL. Migration DDL is not
guaranteed idempotent (plain `CREATE TABLE`, `ALTER TABLE ... ADD
COLUMN`, data backfills), so a rename can fail the deploy or corrupt
state. The same applies to editing the prefix of any applied file for
cosmetic reasons.

## Rules for new migrations

1. Take the **next free numeric prefix** (highest existing prefix + 1).
   Never reuse a prefix, including one from the allowlisted pairs.
2. Name files `NNN_description.sql`: exactly three digits, lowercase
   snake_case. Three digits keep lexicographic order equal to numeric
   order, which the runner relies on.
3. Never rename or delete an applied migration file. Retiring one
   requires a deliberate, reviewed change that also accounts for its
   `schema_migrations` row on every deployed database.

## CI guard

`collector/tests/test_migration_numbering.py` runs in the collector CI
job (`python -m unittest discover -s collector/tests`) and fails when:

- a duplicate numeric prefix appears outside the exact allowlist of the
  five historical pairs above,
- an allowlisted pair changes in any way (file renamed, removed, or a
  third file joins the prefix), so the allowlist cannot rot, or
- a migration file does not match the `NNN_description.sql` shape.
