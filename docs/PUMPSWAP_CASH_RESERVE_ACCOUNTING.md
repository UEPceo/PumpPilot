# PumpSwap quote cash-reserve accounting

## Distinguish trading PnL from cash requirements

PumpSwap quote payloads expose two separate views:

- `all_in_net_pnl_raw`: trading PnL after venue fees and the supplied network, priority and Jito tip scenario values. A configured zero tip in PAPER is a no-tip scenario assumption, not proof that a future routed transaction has zero tip cost. It excludes ATA rent because rent is a refundable balance, not automatically a realized economic loss.
- `all_in_cash_pnl_raw`: a conservative cash-reserve view that also subtracts the full ATA/rent deposit until the actual refund is reconciled. This is not realized economic PnL and must not be used as a permanent loss figure.
- `cash_required_extra_raw`: the additional cash required for execution costs plus the full rent deposit.
- `cash_requirements_complete`: true only when both execution-cost legs and both rent-deposit legs are explicitly known.

A quote can therefore have `costs_complete=true` while `cash_requirements_complete=false`. The first means network, priority and tip fields are populated; the second means rent requirements are also known. Unknown rent never becomes zero.

## Readiness

All quote payloads remain `execution_ready=false`. Quote-time tip assumptions and fee percentiles are forecasts only; they are not realized attempt costs and cannot promote a strategy to positive all-in expectancy. A cost-complete paper quote is not an executable transaction. A wallet-bound transaction builder must establish whether the required ATA/WSOL accounts already exist, derive the exact rent-exempt deposits for missing accounts, simulate the exact transaction, and reconcile actual rent refunds after closure.

The PAPER loop must not use `all_in_cash_pnl_raw` as realized expectancy. Historical realized expectancy must use the attempt ledger and actual rent balance/refund evidence. Keep locked rent as a separately reported capital requirement; only unrecovered rent after a proven close can be classified as realized rent loss.
