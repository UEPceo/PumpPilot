"""Dual-RPC venue vault identity for holder-concentration exclusion.

Operator decision 2026-12-18 (PAPER E2E phase 1): the bonding-curve /
PumpSwap pool vault may be excluded from holder concentration ONLY when
its identity is proven dual-RPC:

1. The venue authority (curve PDA / pool) and, for pools, the base
   vault account are observed in venue state read from two independent
   RPC providers with byte-identical quorum (``fetch_quorum_curve`` /
   ``fetch_dual_rpc_account_batch``) and persisted here with provider
   slots. Boost/mayhem pools are still not quotable, but their pool
   state was read with the same quorum before the quote rejection, so
   their vault identity is recorded on that path too -- no extra RPC
   calls are made for identity.
2. The authority matches the canonical PDA derivation for the mint
   (bonding-curve PDA, or PumpSwap pool index 0 under the Pump
   pool-authority PDA), and the vault token account matches the
   associated-token-account derivation for (authority, mint, holder
   owner program).
3. That exact token account, owned by the authority, is present in
   BOTH agreed holder samples (Alchemy + OrbitFlare).

Anything else is not proven: concentration keeps counting the account
exactly as before (fail-closed). Thresholds are untouched.
"""
from __future__ import annotations

from datetime import datetime, timezone

PUMP_PROGRAM_ID = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
PUMPSWAP_PROGRAM_ID = "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA"
ATA_PROGRAM_ID = "ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL"
WSOL_MINT = "So11111111111111111111111111111111111111112"
VENUE_CURVE = "pump_bonding_curve"
VENUE_POOL = "pumpswap_pool"
# Same freshness bound as holder samples and curve quotes.
VAULT_IDENTITY_FRESH_MS = 120_000
VAULT_IDENTITY_SLOT_SPREAD_MAX = 32


def _pubkey(value: str):
    from solders.pubkey import Pubkey
    return Pubkey.from_string(value)


def _pda(seeds: list[bytes], program_id: str) -> str | None:
    try:
        from solders.pubkey import Pubkey
        address, _bump = Pubkey.find_program_address(seeds, _pubkey(program_id))
        return str(address)
    except Exception:
        return None


def derive_bonding_curve(mint: str) -> str | None:
    try:
        return _pda([b"bonding-curve", bytes(_pubkey(mint))], PUMP_PROGRAM_ID)
    except Exception:
        return None


def derive_pumpswap_pool(mint: str) -> str | None:
    """Canonical Pump migration pool: index 0, creator = pool-authority PDA."""
    try:
        authority = _pda(
            [b"pool-authority", bytes(_pubkey(mint))], PUMP_PROGRAM_ID)
        if authority is None:
            return None
        return _pda(
            [b"pool", (0).to_bytes(2, "little"), bytes(_pubkey(authority)),
             bytes(_pubkey(mint)), bytes(_pubkey(WSOL_MINT))],
            PUMPSWAP_PROGRAM_ID,
        )
    except Exception:
        return None


def derive_vault_token_account(authority: str, mint: str,
                               token_program: str) -> str | None:
    try:
        return _pda(
            [bytes(_pubkey(authority)), bytes(_pubkey(token_program)),
             bytes(_pubkey(mint))],
            ATA_PROGRAM_ID,
        )
    except Exception:
        return None


async def persist_vault_identity(
    conn, *, mint: str, venue: str, authority: str,
    vault_token_account: str | None, token_program: str | None,
    slot: int, provider_a_slot: int | None, provider_b_slot: int | None,
    source: str,
) -> None:
    """Upsert one quorum venue-state vault identity observation."""
    await conn.execute(
        """INSERT INTO collector_venue_vault_observations
             (mint,venue,authority,vault_token_account,token_program,slot,
              provider_a_slot,provider_b_slot,source,observed_at)
           VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,now())
           ON CONFLICT(mint,venue) DO UPDATE SET
             authority=EXCLUDED.authority,
             vault_token_account=EXCLUDED.vault_token_account,
             token_program=EXCLUDED.token_program,
             slot=EXCLUDED.slot,
             provider_a_slot=EXCLUDED.provider_a_slot,
             provider_b_slot=EXCLUDED.provider_b_slot,
             source=EXCLUDED.source,observed_at=now()""",
        mint, venue, authority, vault_token_account, token_program,
        int(slot),
        int(provider_a_slot) if provider_a_slot is not None else None,
        int(provider_b_slot) if provider_b_slot is not None else None,
        source,
    )


def _whole(value) -> int | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError, OverflowError):
        return None


def _observed_ms(identity: dict) -> int | None:
    value = identity.get("observed_at_ms")
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    observed = identity.get("observed_at")
    if isinstance(observed, datetime):
        if observed.tzinfo is None:
            observed = observed.replace(tzinfo=timezone.utc)
        return int(observed.timestamp() * 1000)
    return None


def proven_vault_exclusion(
    *, mint, owner_program, account_sets, identity, now_ms, creator=None,
) -> tuple[dict | None, str]:
    """(provenance, reason). Provenance only on full dual-RPC proof."""
    if not isinstance(mint, str) or not mint:
        return None, "vault_identity_mint_missing"
    if not isinstance(identity, dict) or not identity:
        return None, "vault_identity_missing"
    venue = identity.get("venue")
    if venue not in (VENUE_CURVE, VENUE_POOL):
        return None, "vault_identity_venue_unknown"
    if identity.get("mint") not in (None, mint):
        return None, "vault_identity_mint_mismatch"
    observed_ms = _observed_ms(identity)
    if (observed_ms is None or not isinstance(now_ms, int)
            or not 0 <= now_ms - observed_ms <= VAULT_IDENTITY_FRESH_MS):
        return None, "vault_identity_stale"
    slot_a = _whole(identity.get("provider_a_slot"))
    slot_b = _whole(identity.get("provider_b_slot"))
    if (slot_a is None or slot_b is None
            or abs(slot_a - slot_b) > VAULT_IDENTITY_SLOT_SPREAD_MAX):
        return None, "vault_identity_quorum_slots_missing"
    authority = identity.get("authority")
    expected_authority = (
        derive_bonding_curve(mint) if venue == VENUE_CURVE
        else derive_pumpswap_pool(mint)
    )
    if expected_authority is None:
        return None, "vault_identity_derivation_failed"
    if authority != expected_authority:
        return None, "vault_identity_authority_mismatch"
    if creator is not None and creator == authority:
        return None, "vault_identity_authority_is_creator"
    if not isinstance(owner_program, str) or not owner_program:
        return None, "vault_identity_owner_program_missing"
    stored_program = identity.get("token_program")
    if stored_program not in (None, owner_program):
        return None, "vault_identity_token_program_mismatch"
    vault = derive_vault_token_account(authority, mint, owner_program)
    if vault is None:
        return None, "vault_identity_derivation_failed"
    stored_vault = identity.get("vault_token_account")
    if stored_vault not in (None, vault):
        return None, "vault_identity_vault_account_mismatch"
    if not isinstance(account_sets, list) or len(account_sets) != 2:
        return None, "vault_not_in_both_holder_samples"
    amounts = []
    for accounts in account_sets:
        if not isinstance(accounts, list):
            return None, "vault_not_in_both_holder_samples"
        matches = [
            item for item in accounts
            if isinstance(item, dict) and item.get("token_account") == vault
        ]
        if len(matches) != 1:
            return None, "vault_not_in_both_holder_samples"
        if matches[0].get("owner") != authority:
            return None, "vault_owner_mismatch_in_holder_sample"
        amount = _whole(matches[0].get("amount_raw"))
        if amount is None or amount < 0:
            return None, "vault_amount_unparseable_in_holder_sample"
        amounts.append(amount)
    return {
        "status": "excluded_proven_dual_rpc",
        "venue": venue,
        "authority": authority,
        "vault_token_account": vault,
        "identity_slot": _whole(identity.get("slot")),
        "identity_provider_slots": [slot_a, slot_b],
        "identity_observed_at_ms": observed_ms,
        "identity_source": identity.get("source"),
        "vault_amount_raw_by_provider": [str(amount) for amount in amounts],
    }, "proven"
