from datetime import datetime, timedelta, timezone
import hashlib
import json
import sys

import pytest

from collector.closed_trade_walk_forward import (
    analyze,
    build_report,
    graduation_verdict,
    max_drawdown_fraction,
    normalize_ledger_row,
    main,
)


def ledger_row(index, *, status="closed", buy="100", sell="100", net="0.10", regime=1, sealed=True, fee_cost_lamports=100_000_000):
    opened = datetime(2026, 1, 1, tzinfo=timezone.utc) + timedelta(minutes=index)
    closed = opened + timedelta(seconds=30)
    net_pnl_sol = 0.5 if float(net) >= 0 else -0.5
    net_lamports = int(net_pnl_sol * 1_000_000_000)
    gross_lamports = net_lamports + fee_cost_lamports
    entry_notional_lamports = int(abs(net_pnl_sol / float(net)) * 1_000_000_000) if float(net) else 0
    manifest = {
        "schema_version": 2, "trade_id": f"position-{index}",
        "source": "paper_model_fills", "attempt_count": 2,
        "gross_lamports": gross_lamports,
        "success_cost_lamports": fee_cost_lamports,
        "failed_cost_lamports": 0, "rent_loss_lamports": 0,
        "net_lamports": net_lamports,
        "entry_notional_lamports": entry_notional_lamports,
    }
    digest = hashlib.sha256(json.dumps(
        manifest, sort_keys=True, separators=(",", ":"),
        ensure_ascii=False, allow_nan=False).encode()).hexdigest()
    manifest["manifest_digest"] = digest
    sealed_fields = {
        "outcome_manifest_digest": digest,
        "outcome_gross_lamports": gross_lamports,
        "outcome_success_cost_lamports": fee_cost_lamports,
        "outcome_failed_cost_lamports": 0,
        "outcome_rent_loss_lamports": 0,
        "outcome_net_lamports": net_lamports,
        "manifest_digest": digest,
        "manifest": manifest,
        "attempt_count": 2,
        "gross_lamports": gross_lamports,
        "success_cost_lamports": fee_cost_lamports,
        "failed_cost_lamports": 0,
        "rent_loss_lamports": 0,
        "net_lamports": net_lamports,
        "entry_notional_lamports": entry_notional_lamports,
    } if sealed and status == "closed" else {}
    return {
        **sealed_fields,
        "position_id": f"position-{index}",
        "status": status,
        "opened_at": opened,
        "closed_at": closed if status == "closed" else None,
        "outcome_id": index + 1 if status == "closed" else None,
        "regime": regime,
        "setup": 7,
        "net_return_fraction": net,
        "outcome_closed_at": closed if status == "closed" else None,
        "source": "reconciled_paper_fill_ledger" if status == "closed" else None,
        "scored_net_return_fraction": net if status == "closed" else None,
        "scored_net_pnl_sol": str(0.5 if float(net) >= 0 else -0.5) if status == "closed" else "0",
        "scored_entry_notional_sol": str(abs(0.5 / float(net))) if status == "closed" else "0",
        "fills_net_pnl_sol": str(0.5 if float(net) >= 0 else -0.5) if status == "closed" else "0",
        "position_net_pnl_sol": str(0.5 if float(net) >= 0 else -0.5) if status == "closed" else "0",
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


def test_walk_forward_purges_positions_opened_before_training_cutoff():
    rows = []
    for index in range(600):
        row, reason = normalize_ledger_row(ledger_row(index, net="0.09"))
        assert reason is None
        rows.append(row)
    # First OOS row closes after the cutoff but opened before training
    # selection was possible. It must not enter any OOS return series.
    rows[300]["opened_at"] = rows[299]["closed_at"]
    report = analyze(rows)
    assert report["folds"][0]["purged_overlapping_positions"] == 1
    assert report["folds"][0]["test_n_after_purge"] == 89
    assert report["oos_selected_closed_trades"] == 299
    assert "purging_rule" in report


def test_database_study_requires_explicit_paper_account_scope(monkeypatch):
    monkeypatch.setattr(sys, "argv", ["closed_trade_walk_forward.py"])
    with pytest.raises(SystemExit) as error:
        main()
    assert error.value.code == 2


def test_closed_trade_rejects_score_or_fill_pnl_mismatch():
    inconsistent_score = ledger_row(10)
    inconsistent_score["scored_net_return_fraction"] = "0.12"
    row, reason = normalize_ledger_row(inconsistent_score)
    assert row is None
    assert reason == "edge_outcome_profit_score_mismatch"

    inconsistent_fill = ledger_row(11)
    inconsistent_fill["fills_net_pnl_sol"] = "0.49"
    row, reason = normalize_ledger_row(inconsistent_fill)
    assert row is None
    assert reason == "fill_position_score_pnl_mismatch"

    inconsistent_notional = ledger_row(12)
    inconsistent_notional["scored_entry_notional_sol"] = "0.4"
    row, reason = normalize_ledger_row(inconsistent_notional)
    assert row is None
    assert reason == "score_return_not_derived_from_net_pnl"


def test_walk_forward_uses_only_training_selected_buckets_and_disjoint_oos():
    rows = []
    for index in range(600):
        value = str(0.09 + ((index * 37) % 101) * 0.0002)
        row, reason = normalize_ledger_row(
            ledger_row(index, net=value, regime=1 + index % 2))
        assert reason is None
        rows.append(row)

    report = analyze(rows)
    assert report["status"] == "reported"
    assert report["oos_selected_closed_trades"] == 300
    assert len(report["folds"]) == 3
    assert all(fold["selected_buckets"] == ["regime=1/setup=7", "regime=2/setup=7"]
               for fold in report["folds"])
    assert report["pooled_selected_oos"]["regime_count"] == 2
    assert report["oos_calibration_before_ms"] == int(
        rows[300]["opened_at"].timestamp() * 1000)
    assert report["selected_oos_series"][0]["opened_at_ms"] == int(
        rows[300]["opened_at"].timestamp() * 1000)
    assert report["pooled_selected_oos"]["fee_drag_fraction"] <= 0.40
    assert sum(fold["selected_bucket_oos"]["n"] for fold in report["folds"]) == 300
    assert report["pooled_selected_oos"]["mean_net_return"] > 0
    assert report["pooled_selected_oos"]["profit_factor"] is None
    assert report["pooled_selected_oos"]["profit_factor_infinite"] is True
    series = report["selected_oos_series"]
    assert len(series) == 300
    assert all(
        item["gross_return_fraction"] is not None
        and item["all_in_cost_fraction"] is not None
        and abs(
            item["gross_return_fraction"]
            - item["all_in_cost_fraction"]
            - item["net_return_fraction"]
        ) <= 2e-9
        for item in series
    )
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



def test_candidate_cohort_reports_failed_launches_and_unsellable_without_return_imputation():
    rows = [
        {"candidate_state": "blocked", "launch_completeness": "invalid",
         "sell_quote_available": False, "sell_depth_to_position_ratio": None, "entry_authorized": False},
        {"candidate_state": "expired", "launch_completeness": "censored",
         "sell_quote_available": True, "sell_depth_to_position_ratio": "0.4", "entry_authorized": False},
        {"candidate_state": "awaiting_evidence", "launch_completeness": "complete",
         "sell_quote_available": True, "sell_depth_to_position_ratio": "1.2", "entry_authorized": False},
        {"candidate_state": "blocked", "launch_completeness": None,
         "sell_quote_available": None, "sell_depth_to_position_ratio": None, "entry_authorized": False},
    ]
    report = build_report([], candidate_rows=rows)
    cohort = report["candidate_risk_cohort"]
    assert cohort["candidate_count"] == 4
    assert cohort["failed_or_censored_launches"] == 2
    assert cohort["observed_unsellable_or_insufficient_depth"] == 2
    assert cohort["observed_sellable_at_checkpoint_size"] == 1
    assert cohort["sellability_unknown"] == 1
    assert cohort["candidate_entry_authorized"] == 0
    assert report["oos_selected_closed_trades"] == 0
    json.dumps(report, allow_nan=False)


def _normalized_series(nets):
    rows = []
    for index, net in enumerate(nets):
        row, reason = normalize_ledger_row(ledger_row(index, net=str(net)))
        assert reason is None
        rows.append(row)
    return rows


def test_max_drawdown_compounds_chronological_equity():
    # 1.0 -> 1.2 -> 0.96 -> 1.056: peak 1.2, trough 0.96 => DD 20%.
    assert abs(max_drawdown_fraction([0.20, -0.20, 0.10]) - 0.20) < 1e-12
    # Order matters: same returns reordered give a different drawdown.
    assert abs(max_drawdown_fraction([-0.20, 0.20, 0.10]) - 0.20) < 1e-12
    assert max_drawdown_fraction([0.01, 0.02]) == 0.0
    assert max_drawdown_fraction([]) is None
    # A wipeout stays wiped; later gains cannot resurrect zero equity.
    assert max_drawdown_fraction([0.50, -1.0, 5.0]) == 1.0


def test_graduation_verdict_names_every_failed_gate():
    verdict = graduation_verdict({
        "n": 299, "profit_factor": 1.20, "profit_factor_infinite": False,
        "max_drawdown_fraction": 0.20, "hac_lcb95": -0.001,
    })
    assert verdict["passed"] is False
    assert verdict["failures"] == [
        "insufficient_oos_closed_trades",
        "profit_factor_below_1_35",
        "max_drawdown_above_15pct",
        "hac_lcb95_not_positive",
        "fee_drag_unavailable",
        "regime_data_unavailable",
    ]
    # Uncomputable metrics fail closed by name, never pass silently.
    verdict = graduation_verdict({"n": 300})
    assert verdict["passed"] is False
    assert "profit_factor_unavailable" in verdict["failures"]
    assert "max_drawdown_unavailable" in verdict["failures"]
    assert "hac_lcb95_unavailable" in verdict["failures"]


def test_graduation_passes_only_when_all_gates_met():
    verdict = graduation_verdict({
        "n": 300, "profit_factor": 1.35, "profit_factor_infinite": False,
        "max_drawdown_fraction": 0.15, "hac_lcb95": 0.0001,
        "fee_drag_fraction": 0.40, "regime_count": 2,
    })
    assert verdict["passed"] is True
    assert verdict["failures"] == []
    # Zero losing OOS trades: PF infinite satisfies the finite PF gate.
    verdict = graduation_verdict({
        "n": 300, "profit_factor": None, "profit_factor_infinite": True,
        "max_drawdown_fraction": 0.0, "hac_lcb95": 0.01,
        "fee_drag_fraction": 0.10, "regime_count": 3,
    })
    assert verdict["passed"] is True


def test_reported_status_requires_graduation_not_just_sample_size():
    # 600 trades -> 300 OOS, but alternating wins/losses keep PF ~1 and
    # HAC LCB negative: sample size alone must not report edge.
    nets = [0.05 if i % 2 == 0 else -0.05 for i in range(600)]
    # Training buckets need mean>0 and HAC>0 to be selected; use a series
    # whose training half is positive and OOS half is not.
    nets = [0.09 + ((i * 37) % 101) * 0.0002 for i in range(300)] + \
           [0.04 if i % 2 == 0 else -0.04 for i in range(300)]
    report = analyze(_normalized_series(nets))
    assert report["oos_selected_closed_trades"] == 300
    assert report["graduation"]["passed"] is False
    assert report["status"] == "failed"
    assert report["graduation"]["failures"]
    json.dumps(report, allow_nan=False)


def test_insufficient_sample_stays_insufficient_data_with_named_failures():
    report = analyze(_normalized_series([0.10] * 10))
    assert report["status"] == "insufficient_data"
    assert "insufficient_oos_closed_trades" in report["graduation"]["failures"]


def test_graduation_fee_drag_and_regime_gates_fail_closed():
    base = {
        "n": 300, "profit_factor": 2.0, "profit_factor_infinite": False,
        "max_drawdown_fraction": 0.05, "hac_lcb95": 0.01,
        "fee_drag_fraction": 0.20, "regime_count": 2,
    }
    assert graduation_verdict(base)["passed"] is True
    verdict = graduation_verdict({**base, "fee_drag_fraction": 0.41})
    assert verdict["passed"] is False
    assert "fee_drag_above_40_pct_of_gross" in verdict["failures"]
    verdict = graduation_verdict({**base, "fee_drag_fraction": None})
    assert "fee_drag_unavailable" in verdict["failures"]
    verdict = graduation_verdict({**base, "regime_count": 1})
    assert "insufficient_regimes" in verdict["failures"]
    verdict = graduation_verdict({**base, "regime_count": None})
    assert "regime_data_unavailable" in verdict["failures"]


def test_single_regime_or_unsealed_oos_never_reports():
    # 600 profitable closes in ONE regime: graduation must fail on
    # regime spread even with sealed fee data present.
    rows = []
    for index in range(600):
        value = str(0.09 + ((index * 37) % 101) * 0.0002)
        row, reason = normalize_ledger_row(ledger_row(index, net=value, regime=1))
        assert reason is None
        rows.append(row)
    report = analyze(rows)
    assert report["status"] == "failed"
    assert "insufficient_regimes" in report["graduation"]["failures"]
    # Two regimes but no sealed manifest: fee drag is unavailable
    # and graduation fails closed instead of assuming zero fees.
    rows = []
    for index in range(600):
        value = str(0.09 + ((index * 37) % 101) * 0.0002)
        row, reason = normalize_ledger_row(
            ledger_row(index, net=value, regime=1 + index % 2, sealed=False))
        assert reason is None
        assert row["gross_lamports"] is None
        rows.append(row)
    report = analyze(rows)
    assert report["status"] == "failed"
    assert "fee_drag_unavailable" in report["graduation"]["failures"]


def test_tampered_sealed_manifest_excludes_row():
    raw = ledger_row(7)
    raw["manifest"] = {**raw["manifest"], "gross_lamports": 1}
    row, reason = normalize_ledger_row(raw)
    assert row is None
    assert reason == "sealed_manifest_digest_mismatch"
