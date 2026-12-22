from __future__ import annotations

import hashlib
import json

import pytest

from collector.jito_experiment_collector import (
    SQL,
    build_observed_opportunities,
    load_jito_experiment_scheduler_config,
)
from collector.jito_experiment_scheduler import match_opportunity_candidates


def row(**overrides):
    value = {
        "signature": "5" * 64,
        "event_index": 2,
        "program_id": "Pump1111111111111111111111111111111111111",
        "mint": "So11111111111111111111111111111111111111112",
        "actor_wallet": "11111111111111111111111111111111",
        "observed_at_ms": 1_800_000_000_000,
        "snapshot_id": 42,
        "pair_address": "11111111111111111111111111111111",
        "price_usd": "0.001",
        "liquidity_usd": "12000",
        "volume_m5_usd": "350",
        "buys_m5": 12,
        "sells_m5": 4,
    }
    value.update(overrides)
    return value


def test_projector_uses_real_event_identity_and_snapshot_digest():
    first = row()
    projected = build_observed_opportunities([first], region="eu-frankfurt")
    assert len(projected) == 1
    item = projected[0]
    assert item["opportunity_id"] == "5" * 64 + ":2:Pump1111111111111111111111111111111111111"
    assert item["observed_at_ms"] == first["observed_at_ms"]
    assert item["region"] == "eu-frankfurt"
    assert item["actor_wallet"] == first["actor_wallet"]
    assert item["regime"] == "unclassified"
    assert item["market_context_sha256"] == hashlib.sha256(json.dumps({
        "snapshot_id": 42, "pair_address": first["pair_address"],
        "price_usd": "0.001", "liquidity_usd": "12000",
        "volume_m5_usd": "350", "buys_m5": 12, "sells_m5": 4,
    }, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()).hexdigest()


def test_projector_does_not_fabricate_invalid_timestamp_or_event_identity():
    projected = build_observed_opportunities([
        row(observed_at_ms=True),
        row(event_index=True),
        row(signature=None),
    ], region="eu")
    assert projected == []


def test_context_digest_changes_when_market_snapshot_changes():
    first = build_observed_opportunities([row()], region="eu")[0]
    second = build_observed_opportunities([row(liquidity_usd="13000")], region="eu")[0]
    assert first["market_context_sha256"] != second["market_context_sha256"]


def test_scheduler_is_disabled_by_default(monkeypatch):
    monkeypatch.delenv("COLLECTOR_JITO_EXPERIMENT_SCHEDULER_ENABLED", raising=False)
    monkeypatch.delenv("JITO_EXPERIMENT_REGION", raising=False)
    enabled, interval, region = load_jito_experiment_scheduler_config()
    assert enabled is False and interval == 15.0 and region == "disabled"


def test_enabled_scheduler_requires_explicit_region(monkeypatch):
    monkeypatch.setenv("COLLECTOR_JITO_EXPERIMENT_SCHEDULER_ENABLED", "true")
    monkeypatch.delenv("JITO_EXPERIMENT_REGION", raising=False)
    with pytest.raises(RuntimeError, match="region_required"):
        load_jito_experiment_scheduler_config()


def test_enabled_scheduler_accepts_explicit_region(monkeypatch):
    monkeypatch.setenv("COLLECTOR_JITO_EXPERIMENT_SCHEDULER_ENABLED", "true")
    monkeypatch.setenv("JITO_EXPERIMENT_REGION", "eu-frankfurt")
    enabled, interval, region = load_jito_experiment_scheduler_config()
    assert enabled is True and region == "eu-frankfurt"
    assert 5.0 <= interval <= 300.0


def test_query_requires_dual_provider_confirmed_positive_buy_and_fresh_market_context():
    assert "e.relation='bought'" in SQL
    assert "d.direction_consistent=TRUE" in SQL
    assert "d.token_delta_raw>0" in SQL
    assert "count(DISTINCT src.provider_id)" in SQL
    assert "src.provider_id=ANY($2::text[])" in SQL
    assert "interval '30 seconds'" in SQL
    assert "NOT EXISTS" in SQL
    assert "jito_landing_experiment_assignments" in SQL



def test_same_actor_buys_are_not_matched_as_independent_opportunities():
    rows = [
        row(signature="1" * 64, actor_wallet="wallet-a", observed_at_ms=1_800_000_000_000),
        row(signature="2" * 64, actor_wallet="wallet-a", observed_at_ms=1_800_000_000_100),
        row(signature="3" * 64, actor_wallet="wallet-b", observed_at_ms=1_800_000_000_200),
    ]
    candidates = build_observed_opportunities(rows, region="eu")
    pairs, unmatched = match_opportunity_candidates(candidates)
    assert len(pairs) == 1
    assert unmatched == 1
    assert {pairs[0][0]["actor_wallet"], pairs[0][1]["actor_wallet"]} == {"wallet-a", "wallet-b"}
