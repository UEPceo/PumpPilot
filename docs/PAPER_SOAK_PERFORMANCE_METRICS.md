# Paper soak performance metrics

Every scaled synthetic paper-soak tier reports both execution-integrity and economic diagnostics.

The JSON summary includes:
- win rate, gross profit and gross loss;
- average winning and losing trade;
- profit factor (JSON `null` when gross loss is zero);
- net PnL and per-trade expectancy;
- total filled entry notional and net return on that notional;
- maximum peak-to-trough drawdown of the cumulative realized-PnL curve;
- a separate `profitability_gate` and `execution_integrity_status`.

A run may therefore have `execution_integrity_status=passed` while `profitability_gate=fail`. This is intentional: deterministic accounting, trace integrity, idempotency and closure checks passing do not imply a profitable strategy.

All these tiers use synthetic fixtures. The return-on-notional ratio is only a fixture diagnostic, not a forecast or live return estimate. A positive profitability gate on synthetic data would still not validate a strategy; only timestamped mainnet replay and out-of-sample paper results with calibrated all-in costs can do that.
