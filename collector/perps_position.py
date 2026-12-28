"""Perps risk mirror: isolated-margin position math for the shadow runtime.

A Decimal port of the offline research simulator
(``perps_sim.py``, 2026-12-27), which mirrors Hyperliquid's published
margining/liquidation mechanics (spec section 5.2):

- maintenance margin fraction ``mmr = 1 / (2 * max_leverage)`` --
  maintenance is half the initial margin at max leverage; margin
  tiers are ignored, which is prudent at the sizes simulated;
- liquidation price from the isolated-margin identity, recomputed
  with cumulative funding included:
  long ``(P0*Q + F + entry_fee - M) / (Q*(1-mmr))``,
  short ``(M - F - entry_fee + P0*Q) / (Q*(1+mmr))``,
  where F is net funding PAID so far (negative if received);
- backstop: if account value at the liquidation touch is already at
  or below ``(2/3)*mmr*notional``, the venue's backstop takes the
  residue (returned = 0);
- book liquidation: fill at the liquidation price plus an extra
  adverse slippage; the trader keeps the account value at that fill;
- inner buffer (spec 5.3): margin ratio below ``1.5 * mmr`` marks the
  position for a designed exit (``buffer_exit``).

The one deliberate deviation from the offline simulator: fill
slippage is not a flat 5 bps. The shadow runtime passes the
book-derived slippage it measured from the collected L2 snapshot
(half-spread plus depth impact, floored at the offline 5 bps), so a
sealed outcome's costs come from the collected book, not a constant.
Fees stay the venue's published base-tier taker rate, pinned into
every outcome's fee state.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal

TAKER_FEE_RATE = Decimal("0.00045")
SLIPPAGE_FLOOR_BPS = Decimal("5")
LIQ_EXTRA_SLIP_BPS = Decimal("10")
BUFFER_MULT = Decimal("1.5")
BPS = Decimal("10000")


def mmr_for(max_leverage: int) -> Decimal:
    """Maintenance margin fraction for a venue max leverage."""
    if max_leverage < 1:
        raise ValueError("perps_max_leverage_invalid")
    return Decimal(1) / (Decimal(2) * Decimal(max_leverage))


def slippage_bps(book: dict | None) -> Decimal:
    """Adverse fill slippage from a collected L2 aggregate row.

    Half the spread plus the depth-walk impact the runtime computed
    for the order size, floored at the offline design's 5 bps; a
    missing book reads as the floor (majors, small size) and the
    outcome records which source priced the fill.
    """
    if not book:
        return SLIPPAGE_FLOOR_BPS
    spread = book.get("spread_bps")
    impact = book.get("impact_bps")
    total = SLIPPAGE_FLOOR_BPS
    if spread is not None:
        total = max(total, Decimal(spread) / 2)
    if impact is not None:
        total += Decimal(impact)
    return total


def apply_slippage(price: Decimal, side: str, bps: Decimal,
                   *, entering: bool) -> Decimal:
    """Adverse fill price: entering a long pays up, exiting pays down."""
    adverse = (side == "long") == entering
    factor = Decimal(1) + bps / BPS if adverse else Decimal(1) - bps / BPS
    return price * factor


@dataclass
class PerpPosition:
    """One isolated-margin simulated position, carried tick by tick."""

    asset: str
    side: str  # 'long' | 'short'
    leverage: int
    max_leverage: int
    margin_usd: Decimal
    size: Decimal
    entry_price: Decimal  # fill price (after entry slippage)
    entry_fee_usd: Decimal
    funding_paid_usd: Decimal = Decimal(0)
    min_margin_ratio: Decimal | None = None
    min_dist_liq_pct: Decimal | None = None
    buffer_breached: bool = False
    features: dict = field(default_factory=dict)
    fee_state: dict = field(default_factory=dict)

    @property
    def side_sign(self) -> int:
        return 1 if self.side == "long" else -1

    @property
    def mmr(self) -> Decimal:
        return mmr_for(self.max_leverage)

    def account_value(self, price: Decimal) -> Decimal:
        return (self.margin_usd - self.entry_fee_usd
                + self.side_sign * (price - self.entry_price) * self.size
                - self.funding_paid_usd)

    def liq_price(self) -> Decimal:
        q, m, f, p0 = (self.size, self.margin_usd,
                       self.funding_paid_usd, self.entry_price)
        ef, mmr = self.entry_fee_usd, self.mmr
        if self.side == "long":
            return (p0 * q + f + ef - m) / (q * (Decimal(1) - mmr))
        return (m - f - ef + p0 * q) / (q * (Decimal(1) + mmr))

    def backstop_price(self) -> Decimal:
        q, m, f, p0 = (self.size, self.margin_usd,
                       self.funding_paid_usd, self.entry_price)
        ef = self.entry_fee_usd
        two_thirds = (Decimal(2) / Decimal(3)) * self.mmr
        if self.side == "long":
            return (p0 * q + f + ef - m) / (q * (Decimal(1) - two_thirds))
        return (m - f - ef + p0 * q) / (q * (Decimal(1) + two_thirds))

    def apply_funding(self, rate: Decimal, oracle_px: Decimal) -> None:
        """One hourly settlement: longs pay when the rate is positive.

        The venue charges on size * oracle price (spec 3.1), not on
        the entry notional.
        """
        self.funding_paid_usd += (
            self.side_sign * self.size * oracle_px * rate)

    def observe(self, mark_px: Decimal) -> str | None:
        """Advance the mirror with one collected mark observation.

        Updates telemetry and returns 'liquidated_backstop',
        'liquidated_book' or None. The shadow samples snapshots, not
        bars, so the adverse extreme is the observed mark itself:
        liquidation is detected at the first collected snapshot at or
        beyond the liquidation price (documented sampling caveat in
        the spec addendum -- it can only understate intra-interval
        excursions, never invent one).

        Class rule, exactly the offline simulator's: account value
        at the observed mark at or below (2/3)*mmr*notional means
        the venue's backstop takes the residue; at or below the
        liquidation price with value above that line, the book
        liquidates and the trader keeps what is left. (The backstop
        price formula therefore sits just beyond the liquidation
        price: value falls to (2/3)*mmr*notional only after price
        passes the mmr line.)
        """
        av = self.account_value(mark_px)
        notional = self.size * mark_px
        if notional <= 0:
            return None
        ratio = av / notional
        if self.min_margin_ratio is None or ratio < self.min_margin_ratio:
            self.min_margin_ratio = ratio
        p_liq = self.liq_price()
        dist = abs(mark_px - p_liq) / mark_px
        if self.min_dist_liq_pct is None or dist < self.min_dist_liq_pct:
            self.min_dist_liq_pct = dist
        if ratio < BUFFER_MULT * self.mmr:
            self.buffer_breached = True
        crossed = (mark_px <= p_liq if self.side == "long"
                   else mark_px >= p_liq)
        if not crossed:
            return None
        if av <= (Decimal(2) / Decimal(3)) * self.mmr * notional:
            return "liquidated_backstop"
        return "liquidated_book"

    def liquidation_fill(self, outcome_class: str) -> Decimal:
        """Fill price for a liquidation seal.

        Book: at the liquidation price plus the extra adverse
        slippage. Backstop: the fill price is irrelevant to the
        seal (the venue takes the residue; net is -margin), so the
        liquidation price is recorded for provenance.
        """
        p_liq = self.liq_price()
        if outcome_class == "liquidated_backstop":
            return p_liq
        if self.side == "long":
            return p_liq * (Decimal(1) - LIQ_EXTRA_SLIP_BPS / BPS)
        return p_liq * (Decimal(1) + LIQ_EXTRA_SLIP_BPS / BPS)

    def seal_liquidation(self, outcome_class: str) -> dict:
        fill = self.liquidation_fill(outcome_class)
        gross = self.side_sign * (fill - self.entry_price) * self.size
        if outcome_class == "liquidated_backstop":
            exit_fee = Decimal(0)
            net = Decimal(0) - self.margin_usd  # residue taken
        else:
            exit_fee = TAKER_FEE_RATE * self.size * fill
            returned = max(Decimal(0),
                           self.account_value(fill) - exit_fee)
            net = returned - self.margin_usd
        return {
            "exit_price": fill,
            "gross_pnl_usd": gross,
            "exit_fee_usd": exit_fee,
            "net_pnl_usd": net,
            "exit_reason": outcome_class,
            "outcome_class": outcome_class,
        }

    def seal_close(self, raw_price: Decimal, slip_bps: Decimal,
                   reason: str) -> dict:
        """Designed exit at an observed mark, with book slippage."""
        fill = apply_slippage(raw_price, self.side, slip_bps,
                              entering=False)
        exit_fee = TAKER_FEE_RATE * self.size * fill
        gross = self.side_sign * (fill - self.entry_price) * self.size
        net = gross - self.entry_fee_usd - exit_fee - self.funding_paid_usd
        return {
            "exit_price": fill,
            "gross_pnl_usd": gross,
            "exit_fee_usd": exit_fee,
            "net_pnl_usd": net,
            "exit_reason": reason,
            "outcome_class": "closed",
        }
