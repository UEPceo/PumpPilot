from datetime import datetime, timedelta, timezone
import json

from collector.closed_trade_walk_forward import (
    analyze,
    build_report,
    normalize_ledger_row,
)


def ledger_row(index, *, status="closed", buy="100", sell="100", net="0.10"):
    opened = datetime(2026, 1, 1, tzinfo=timezone.utc) + timedelta(minutes=index)
    closed = opened + timedelta(seconds=30)
    return {
        "position_id": f"position-{index}",
        "status": status,
        "opened_at": opened,
        "closed_at": closed if status == "closed" else None,
        "outcome_id": index + 1 if status == "closed" else None,
        "regime": 1,
        "setup": 7,
        "net_return_fraction": net,
        "outcome_closed_at": closed if status == "closed" else None,
        "source": "reconciled_paper_fill_ledger" if status == "closed" else None,
        "scored_net_return_fraction": net if status == "closed" else None,
        "scored_net_pnl_sol": "0.5" if status == "closed" else "0",
        "scored_entry_notional_sol": str(0.5 / float(net)) if status == "closed" else "0",
        "fills_net_pnl_sol": "0.5" if status == "closed" else "0",
        "position_net_pnl_sol": "0.5" if status == "closed" else "0",
        "buy_qty": buy,
        "sell_qty": sell,
        "fill_count": 2,
    }


def test_closed_trade_requires_exact_fill_reconciliation_and_outcome():
    row, reason = normalize_ledger_row(ledger_row(1))
    assert reason is None
    assert row["bucket"] == "regime=1/setup=7"

    row, reason = normalize_ledger_row(ledger_row(2, sell="99"))
    assert row is None
    assert reason == "buy_sell_quantity_not_reconciled"

    row, reason = normalize_ledger_row(ledger_row(3, status="open"))
    assert row is None
    assert reason == "position_not_closed"


def test_walk_forward_uses_only_training_selected_buckets_and_disjoint_oos():
    rows = []
    for index in range(600):
        value = str(0.09 + ((index * 37) % 101) * 0.0002)
        row, reason = normalize_ledger_row(ledger_row(index, net=value))
        assert reason is None
        rows.append(row)

    report = analyze(rows)
    assert report["status"] == "reported"
    assert report["oos_selected_closed_trades"] == 300
    assert len(report["folds"]) == 3
    assert all(fold["selected_buckets"] == ["regime=1/setup=7"] for fold in report["folds"])
    assert sum(fold["selected_bucket_oos"]["n"] for fold in report["folds"]) == 300
    assert report["pooled_selected_oos"]["mean_net_return"] > 0
    assert report["pooled_selected_oos"]["profit_factor"] is None
    assert report["pooled_selected_oos"]["profit_factor_infinite"] is True
    json.dumps(report, allow_nan=False)


def test_empty_or_small_samples_never_claim_reported():
    report = analyze([])
    assert report["status"] == "insufficient_data"
    assert report["oos_selected_closed_trades"] == 0


def test_build_report_counts_unreconciled_and_duplicate_positions():
    valid = ledger_row(1)
    invalid = ledger_row(2, sell="0")
    duplicate = dict(valid)
    report = build_report([valid, invalid, duplicate])
    assert report["excluded"]["buy_sell_quantity_not_reconciled"] == 1
    assert report["excluded"]["duplicate_position_id"] == 1
