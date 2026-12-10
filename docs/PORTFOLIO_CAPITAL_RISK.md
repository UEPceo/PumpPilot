# Portfolio capital and open-position controls

Paper accounts now have capital-aware entry limits enforced twice: in the Rust PaperBook and transactionally in PostgreSQL. The database is authoritative for persisted entries.

Default paper-account policy:
- Starting fictitious capital: 10 SOL.
- Maximum simultaneous open positions: 1.
- Maximum open positions per mint: 1.
- Maximum cost basis plus entry fee per position: 10% of current paper equity.
- Maximum aggregate open cost basis: 60% of current paper equity.
- Minimum uncommitted reserve: 30% of current paper equity.
- Remaining 10% is an additional unallocated buffer.

The cap is 1, not 5: the account risk snapshot has no mark-to-market, so it
goes "partial" with any open position and the Rust decoder drops the account
component, which already blocks a second entry. Migration
`063_paper_single_open_position_and_risk_review.sql` aligns the stored
policy with that real maximum
instead of advertising a cap the loop cannot reach. Restoring a higher cap
needs executable mark-to-market for open positions first.

Equity is starting fictitious capital plus reconciled realized net PnL. Open exposure is the sum of remaining position cost basis, including entry fees. Unrealized gains are not credited to equity. The paper book does not have authoritative executable mark prices, so the control is deliberately based on committed cost basis rather than speculative mark-to-market gains.

Every entry is rejected when it would breach the concurrent position cap, per-mint cap, single-position cap, aggregate exposure cap, or cash reserve. The collector locks the paper account row before checking capital and writing an entry. Exits take the same account lock so realized PnL updates and new-entry calculations are serialized. Different idempotency keys therefore cannot race to consume the same remaining paper capital.

The Rust PaperBook has matching defaults and exposes a portfolio snapshot with equity, open exposure, available-after-reserve capital and remaining position slots. If an operator changes account risk columns in PostgreSQL, the runtime's PortfolioRiskConfig must be set to the same values. The database still rejects any persisted entry that exceeds its account-level limits.

Migration `016_portfolio_exposure_limits.sql` adds:
- `starting_capital_sol`
- `max_open_positions`
- `max_positions_per_mint`
- `max_single_position_fraction`
- `max_aggregate_exposure_fraction`
- `reserve_fraction`

This is paper-only accounting. It is not a wallet balance, does not reserve real SOL and does not authorize live transactions. The portfolio limits reduce uncontrolled stacking but do not guarantee a maximum realized loss because price gaps and unavailable exits remain possible.

## LIVE calibration risk limits

The LIVE calibration limits are separate and USD-denominated:
`docs/LIVE_CALIBRATION_RISK.md` (Rust gate `engine/src/live_risk.rs`,
PostgreSQL layer `collector/live_risk.py`, migration 064). Same
structure — per-trade cap, max open positions, daily and total loss
limits with an automatic halt and explicit re-arm, per-bucket loss caps,
60-day window — but for $50-$100 of real capital, and enforced without
touching any PAPER limit above.
