"""Read-only Liquidity Hub domain model and quantitative analysis.

Prepared by ChatGPT (OpenAI) for PumpPilot PR #764, 2026-12-27.
This module is deliberately isolated from trading/execution code. It has no
RPC client, wallet, signer, transaction builder, broadcaster, or persistence.
Protocol adapters must normalize verified on-chain/source observations into
these types before analysis.

All monetary/rate calculations use Decimal. Missing costs or incomplete
identity evidence never silently become zero and prevent a net-yield ranking.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation, localcontext
from enum import Enum
from typing import Iterable, Optional, Sequence


ZERO = Decimal("0")
ONE = Decimal("1")
DAYS_PER_YEAR = Decimal("365")
BPS = Decimal("10000")


class PoolKind(str, Enum):
    CPMM = "cpmm"
    CLMM = "clmm"
    DLMM = "dlmm"
    UNKNOWN = "unknown"


class DataQuality(str, Enum):
    VERIFIED = "verified"
    PARTIAL = "partial"
    UNVERIFIED = "unverified"
    STALE = "stale"
    INVALID = "invalid"


class RiskLevel(str, Enum):
    LOW = "low"
    MODERATE = "moderate"
    HIGH = "high"
    CRITICAL = "critical"
    UNKNOWN = "unknown"


def decimal_value(value: object, *, field_name: str, allow_zero: bool = True) -> Decimal:
    """Parse a finite Decimal; reject bool, NaN, infinity and invalid strings."""
    if isinstance(value, bool) or value is None:
        raise ValueError(f"{field_name} must be a finite decimal")
    try:
        result = value if isinstance(value, Decimal) else Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError):
        raise ValueError(f"{field_name} must be a finite decimal") from None
    if not result.is_finite() or result < ZERO or (not allow_zero and result == ZERO):
        raise ValueError(f"{field_name} is outside its valid range")
    return result


def _bounded_text(value: object, name: str, limit: int = 128) -> str:
    if not isinstance(value, str):
        raise ValueError(f"{name} must be text")
    value = value.strip()
    if not value or len(value) > limit:
        raise ValueError(f"{name} is empty or too long")
    return value


@dataclass(frozen=True)
class PoolObservation:
    """Normalized pool snapshot. Values are observations, never trusted labels."""

    protocol: str
    pool_address: str
    program_id: str
    mint_a: str
    mint_b: str
    symbol_a: str
    symbol_b: str
    kind: PoolKind
    observed_at_ms: int
    source: str
    slot: Optional[int]
    tvl_usd: Decimal
    volume_24h_usd: Decimal
    fees_24h_usd: Optional[Decimal]
    fee_bps: Optional[Decimal] = None
    incentive_apr_pct: Optional[Decimal] = None
    identity_verified: bool = False
    source_verified: bool = False
    risk_checks_complete: bool = False
    token_risk_flags: tuple[str, ...] = ()
    protocol_risk_flags: tuple[str, ...] = ()
    metadata: dict = field(default_factory=dict, compare=False)

    def __post_init__(self) -> None:
        for name in ("protocol", "pool_address", "program_id", "mint_a", "mint_b", "source"):
            object.__setattr__(self, name, _bounded_text(getattr(self, name), name))
        for name in ("symbol_a", "symbol_b"):
            object.__setattr__(self, name, _bounded_text(getattr(self, name), name, 32))
        if self.mint_a == self.mint_b:
            raise ValueError("pool mints must be distinct")
        if not isinstance(self.kind, PoolKind):
            object.__setattr__(self, "kind", PoolKind(self.kind))
        if isinstance(self.observed_at_ms, bool) or not isinstance(self.observed_at_ms, int) or self.observed_at_ms <= 0:
            raise ValueError("observed_at_ms must be a positive Unix timestamp in milliseconds")
        if self.slot is not None and (isinstance(self.slot, bool) or not isinstance(self.slot, int) or self.slot < 0):
            raise ValueError("slot must be a non-negative integer or None")
        object.__setattr__(self, "tvl_usd", decimal_value(self.tvl_usd, field_name="tvl_usd", allow_zero=False))
        object.__setattr__(self, "volume_24h_usd", decimal_value(self.volume_24h_usd, field_name="volume_24h_usd"))
        if self.fees_24h_usd is not None:
            object.__setattr__(self, "fees_24h_usd", decimal_value(self.fees_24h_usd, field_name="fees_24h_usd"))
        if self.fee_bps is not None:
            fee = decimal_value(self.fee_bps, field_name="fee_bps")
            if fee > BPS:
                raise ValueError("fee_bps cannot exceed 10000")
            object.__setattr__(self, "fee_bps", fee)
        if self.incentive_apr_pct is not None:
            object.__setattr__(self, "incentive_apr_pct", decimal_value(self.incentive_apr_pct, field_name="incentive_apr_pct"))
        for name in ("identity_verified", "source_verified", "risk_checks_complete"):
            if not isinstance(getattr(self, name), bool):
                raise ValueError(f"{name} must be a boolean")
        for name in ("token_risk_flags", "protocol_risk_flags"):
            raw_flags = getattr(self, name)
            if not isinstance(raw_flags, (tuple, list)) or any(
                not isinstance(flag, str) or not flag.strip() or len(flag) > 96
                for flag in raw_flags
            ):
                raise ValueError(f"{name} must contain non-empty strings of at most 96 characters")
            object.__setattr__(self, name, tuple(sorted(set(flag.strip() for flag in raw_flags))))
        if not isinstance(self.metadata, dict):
            raise ValueError("metadata must be a dictionary")


@dataclass(frozen=True)
class CostEstimate:
    """One-time round-trip costs in USD. None means unknown, not zero."""

    entry_network_usd: Optional[Decimal]
    exit_network_usd: Optional[Decimal]
    account_rent_usd: Optional[Decimal]
    entry_swap_usd: Optional[Decimal] = None
    exit_swap_usd: Optional[Decimal] = None
    protocol_cost_usd: Optional[Decimal] = None

    def total_if_complete(self) -> Optional[Decimal]:
        values = (
            self.entry_network_usd, self.exit_network_usd, self.account_rent_usd,
            self.entry_swap_usd, self.exit_swap_usd, self.protocol_cost_usd,
        )
        if any(value is None for value in values):
            return None
        return sum((decimal_value(v, field_name="cost") for v in values), ZERO)


@dataclass(frozen=True)
class YieldEstimate:
    observation_days: Decimal
    fee_apr_pct: Optional[Decimal]
    incentive_apr_pct: Optional[Decimal]
    gross_apr_pct: Optional[Decimal]
    net_apr_pct: Optional[Decimal]
    round_trip_cost_usd: Optional[Decimal]
    cost_complete: bool
    rankable: bool
    reasons: tuple[str, ...]


@dataclass(frozen=True)
class PoolAssessment:
    pool: PoolObservation
    quality: DataQuality
    risk_level: RiskLevel
    risk_score: Optional[Decimal]
    yield_estimate: YieldEstimate
    volume_to_tvl: Decimal
    age_ms: int
    flags: tuple[str, ...]


def constant_product_impermanent_loss(price_ratio: object) -> Decimal:
    """CPMM-only divergence loss as a fraction of HODL value (non-positive).

    price_ratio is final relative price / initial relative price. This formula
    must not be used for CLMM or DLMM positions.
    """
    ratio = decimal_value(price_ratio, field_name="price_ratio", allow_zero=False)
    with localcontext() as ctx:
        ctx.prec = 40
        root = ratio.sqrt()
        loss = (Decimal("2") * root / (ONE + ratio)) - ONE
        return min(loss, ZERO)


def cpmm_il_scenarios(price_ratios: Iterable[object]) -> dict[str, Decimal]:
    """Return IL fractions keyed by the caller-supplied ratio string."""
    result = {}
    for raw in price_ratios:
        ratio = decimal_value(raw, field_name="price_ratio", allow_zero=False)
        result[str(ratio)] = constant_product_impermanent_loss(ratio)
    return result


def _yield_estimate(
    pool: PoolObservation,
    *,
    observation_days: Decimal,
    costs: Optional[CostEstimate],
    capital_usd: Optional[Decimal],
    holding_days: Optional[Decimal],
) -> YieldEstimate:
    days = decimal_value(observation_days, field_name="observation_days", allow_zero=False)
    reasons: list[str] = []
    fee_apr = None
    if days != ONE:
        reasons.append("fee_window_must_match_24h_snapshot")
    elif pool.fees_24h_usd is None:
        reasons.append("fee_revenue_missing")
    else:
        with localcontext() as ctx:
            ctx.prec = 32
            fee_apr = pool.fees_24h_usd * DAYS_PER_YEAR / pool.tvl_usd * Decimal("100")
    incentive = pool.incentive_apr_pct
    if incentive is None:
        reasons.append("incentive_data_incomplete")
    # None means unknown, not zero. An adapter may supply Decimal("0") only
    # after verifying that no active incentive applies to this pool.
    gross = fee_apr + incentive if fee_apr is not None and incentive is not None else None
    cost_total = costs.total_if_complete() if costs is not None else None
    if costs is None or cost_total is None:
        reasons.append("round_trip_costs_incomplete")
    net = None
    if gross is not None and cost_total is not None:
        if capital_usd is None or holding_days is None:
            reasons.append("capital_or_holding_period_missing")
        else:
            capital = decimal_value(capital_usd, field_name="capital_usd", allow_zero=False)
            hold = decimal_value(holding_days, field_name="holding_days", allow_zero=False)
            with localcontext() as ctx:
                ctx.prec = 32
                cost_drag_apr = cost_total / capital * DAYS_PER_YEAR / hold * Decimal("100")
                net = gross - cost_drag_apr
    rankable = net is not None and not reasons
    return YieldEstimate(
        observation_days=days, fee_apr_pct=fee_apr,
        incentive_apr_pct=incentive, gross_apr_pct=gross,
        net_apr_pct=net, round_trip_cost_usd=cost_total,
        cost_complete=cost_total is not None, rankable=rankable,
        reasons=tuple(reasons),
    )


def assess_pool(
    pool: PoolObservation,
    *,
    now_ms: int,
    max_age_ms: int = 120_000,
    observation_days: object = Decimal("1"),
    costs: Optional[CostEstimate] = None,
    capital_usd: Optional[Decimal] = None,
    holding_days: Optional[Decimal] = None,
) -> PoolAssessment:
    """Assess one normalized pool; missing critical evidence makes it unrankable."""
    if isinstance(now_ms, bool) or not isinstance(now_ms, int) or now_ms <= 0:
        raise ValueError("now_ms must be a positive integer")
    if isinstance(max_age_ms, bool) or not isinstance(max_age_ms, int) or max_age_ms <= 0:
        raise ValueError("max_age_ms must be a positive integer")
    future_skew = pool.observed_at_ms - now_ms
    age = max(0, now_ms - pool.observed_at_ms)
    flags = set(pool.token_risk_flags) | set(pool.protocol_risk_flags)
    risk_flags = set(pool.token_risk_flags) | set(pool.protocol_risk_flags)
    if age > max_age_ms:
        flags.add("stale_snapshot")
        risk_flags.add("stale_snapshot")
    if future_skew > 5_000:
        flags.add("future_observation_timestamp")
        risk_flags.add("future_observation_timestamp")
    elif future_skew > 0:
        flags.add("clock_skew_within_tolerance")
    if not pool.identity_verified:
        flags.add("pool_identity_unverified")
        risk_flags.add("pool_identity_unverified")
    if not pool.source_verified:
        flags.add("source_unverified")
        risk_flags.add("source_unverified")
    if not pool.risk_checks_complete:
        flags.add("risk_checks_incomplete")
    if pool.fees_24h_usd is None:
        flags.add("fee_revenue_missing")
    if pool.kind == PoolKind.UNKNOWN:
        flags.add("pool_kind_unknown")
        risk_flags.add("pool_kind_unknown")
    if pool.volume_24h_usd == ZERO:
        flags.add("zero_24h_volume")
        risk_flags.add("zero_24h_volume")
    volume_to_tvl = pool.volume_24h_usd / pool.tvl_usd
    yield_result = _yield_estimate(
        pool, observation_days=decimal_value(observation_days, field_name="observation_days", allow_zero=False),
        costs=costs, capital_usd=capital_usd, holding_days=holding_days,
    )
    flags.update(yield_result.reasons)

    critical = {"mint_authority_unexpected", "freeze_authority_active", "program_id_unverified",
                "pool_identity_unverified", "malicious_token_signal", "unsupported_token_extension",
                "pool_kind_unknown"}
    high = {"source_unverified", "stale_snapshot", "future_observation_timestamp",
            "zero_24h_volume", "rug_signal", "creator_control_risk",
            "liquidity_concentration", "exit_liquidity_weak"}
    if risk_flags & critical:
        risk = RiskLevel.CRITICAL
    elif risk_flags & high:
        risk = RiskLevel.HIGH
    elif risk_flags:
        risk = RiskLevel.MODERATE
    elif not pool.risk_checks_complete:
        # Never label a pool LOW when the required token/protocol checks have
        # not completed, even if no risk flag has been emitted yet.
        risk = RiskLevel.UNKNOWN
    elif pool.identity_verified and pool.source_verified:
        risk = RiskLevel.LOW
    else:
        risk = RiskLevel.UNKNOWN

    if "future_observation_timestamp" in flags:
        quality = DataQuality.INVALID
    elif "stale_snapshot" in flags:
        quality = DataQuality.STALE
    elif "pool_identity_unverified" in flags or "source_unverified" in flags:
        quality = DataQuality.UNVERIFIED
    else:
        quality = DataQuality.PARTIAL if flags else DataQuality.VERIFIED
    return PoolAssessment(
        pool=pool, quality=quality, risk_level=risk, risk_score=None,
        yield_estimate=yield_result, volume_to_tvl=volume_to_tvl,
        age_ms=age, flags=tuple(sorted(flags)),
    )


def rank_opportunities(assessments: Sequence[PoolAssessment]) -> list[PoolAssessment]:
    """Return only fully rankable assessments, ordered by score then net APR.

    Unrankable pools are deliberately omitted; callers should expose them in a
    separate 'insufficient data' view rather than silently treating unknowns
    as zero-risk/zero-cost.
    """
    eligible = [
        item for item in assessments
        if item.yield_estimate.rankable
        and item.yield_estimate.net_apr_pct is not None
        and item.risk_level in (RiskLevel.LOW, RiskLevel.MODERATE)
        and item.pool.risk_checks_complete
        and item.quality == DataQuality.VERIFIED
    ]
    # No opaque composite score: order by estimated net APR, then observed
    # volume/TVL as a liquidity-activity tie-breaker. This is a shortlist,
    # not a prediction or an investment instruction.
    return sorted(
        eligible,
        key=lambda item: (item.yield_estimate.net_apr_pct, item.volume_to_tvl),
        reverse=True,
    )
