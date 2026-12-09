"""Separate a stale-input entry freeze from a risk or integrity latch.

A stale or missing-input freeze can be released once those inputs are healthy.
A risk-limit or integrity latch cannot be released by that path. Nothing here
auto-clears `paused`.
"""
from __future__ import annotations

STALE = "stale_or_missing_inputs"
RISK = "risk_limit"
INTEGRITY = "integrity"
STALE_REASONS = frozenset({
    "feed_unhealthy",
    "invalid_market_measurement",
    "onchain_evidence_stale_incomplete_or_unconfirmed",
    "indicator_candles_stale_incomplete_or_unavailable",
    "sell_quote_stale_or_unavailable",
})
COMMANDS = frozenset({"latch_stale", "latch_risk", "latch_pause", "release_stale"})


def directive_freeze_command(action: str, reason: str) -> str | None:
    """Map a position directive onto an account freeze command, if it has one."""
    if action not in {"freeze_new_entries", "pause_strategy"}:
        return None
    tokens = [part for part in reason.split("|") if part]
    stale_only = bool(tokens) and all(token in STALE_REASONS for token in tokens)
    if action == "pause_strategy":
        return "latch_pause"
    if stale_only:
        return "latch_stale"
    return "latch_risk"


def next_entry_freeze_state(
    paused: bool, entries_frozen: bool, cause: str | None, command: str,
) -> tuple[bool, bool, str | None]:
    """Return the next `(paused, entries_frozen, cause)` or refuse the command.

    `entries_frozen` is accepted so callers can pass the stored row through.
    A paused account is never a releasable stale freeze. Integrity is sticky.
    """
    del entries_frozen
    if command not in COMMANDS:
        raise ValueError("entry_freeze_command_rejected")
    if cause in {None, ""}:
        cause = None
    elif cause not in {STALE, RISK, INTEGRITY}:
        raise ValueError("entry_freeze_cause_rejected")
    # A paused account is never a releasable stale freeze, even when the
    # stored cause is stale: the pause itself is an integrity-class latch.
    if command == "release_stale":
        if paused or cause != STALE:
            raise ValueError("stale_entry_freeze_not_releasable")
        return False, False, None
    # A risk latch is never laundered into an integrity latch, even on an
    # already paused account: risk_limit has its own audited recovery path
    # (operator risk review) and must not become clearable by a plain
    # operator unpause of an integrity pause.
    if command == "latch_risk" or cause == RISK:
        return paused, True, RISK
    if paused:
        return True, True, INTEGRITY
    if command == "latch_pause":
        return True, True, RISK
    return False, True, STALE
