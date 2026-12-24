"""Raw-payload pruning policy for ``collector_raw_notifications``.

Why this exists (2026-12-16, second disk/IO incident of the day): ingestion
writes ~4,700 rows/min (~2.1 KB/row) into the raw table and every row carried
the full provider notification JSON in ``raw_payload`` — including the
majority that the log prefilter classifies terminal (``failed_transaction`` /
``no_matching_instruction``) in the same insert. An audit of every consumer
showed nothing ever reads ``raw_payload`` back: decode fetches the transaction
by signature (or reuses ``raw_transaction``), the Alchemy tiebreaker compares
fresh RPC views, replay/edge-study read decoded events, and slot coverage
reads metadata columns only. The payload was write amplification with no
reader: heap + TOAST + WAL + index maintenance on a QEMU disk that also has
to serve PAPER evidence reads (iowait 30-41%, evidence endpoint >30 s).

Policy, fail-closed:

- ``pending`` rows admitted as ``trade``/``unknown`` (batch 18) store a
  light stub at insert (``_pruned`` + ``prune_reason`` only: no canonical
  JSON, no MD5, no size -- that work per row was itself CPU). Production
  2026-12-24 held 5.3M pending rows / ~10 GB of payload nobody reads
  back; pending rows without logs are already the normal state for the
  hot/graph/slot-coverage producers, which insert small synthetic
  payloads. Decode fetches by signature or reuses ``raw_transaction``,
  so the stub changes no decode path. ``pending`` rows admitted as
  ``create`` -- or with no/unknown admission class, fail-closed -- keep
  the full payload, as do ``transaction_unavailable`` rows.
- ``decode_error`` rows keep ``raw_transaction``: they are decoder-bug
  evidence for operator review and are never expired or deleted by
  retention either. Their ``raw_payload`` is whatever insert stored
  (full for create/unknown-admission, light stub for trade/unknown).
- Terminal rows (``decoded``, ``no_matching_instruction``,
  ``failed_transaction``, ``expired``) keep metadata (provider, signature,
  slot, program, status, decoder version, timestamps, transaction index)
  plus a stub recording the pruned payload's size and an MD5 fingerprint.
  The classification that made the row terminal is already recorded in
  ``decode_status``/``decoder_version``; the logs that produced it are not
  re-read by any code path.
- ``raw_transaction`` is kept for ``decoded`` rows (offline re-decode after a
  decoder upgrade reuses it instead of re-fetching) and pruned for
  ``failed_transaction`` / ``no_matching_instruction`` / ``expired`` rows.
  A ``no_matching_instruction`` row re-claimed after a decoder upgrade then
  re-fetches by signature; if the free RPC no longer serves it, the row goes
  ``transaction_unavailable`` — degraded evidence, never fabricated.

What is lost: the verbatim provider notification logs for terminal rows, and
the hydrated transaction body for failed/no-matching/expired rows. What is
kept: everything any live path reads, the dual-provider decoded evidence in
``collector_decoded_events``/``collector_decoded_event_sources``, and a
fingerprint + size proving what was pruned. The fingerprint is MD5 of the
canonical JSON (Python-side, at insert) or of the JSONB text representation
(SQL-side, at transition); it is an audit fingerprint, not a security hash.
"""
from __future__ import annotations

import hashlib
import json

# Statuses whose raw_payload may be pruned to a stub at a terminal
# transition. Deliberately excludes 'pending' (its insert-time light
# stub is admission-scoped, see stored_payload),
# 'transaction_unavailable' and 'decode_error'.
PRUNABLE_PAYLOAD_STATUSES = frozenset({
    "decoded",
    "no_matching_instruction",
    "failed_transaction",
    "expired",
})

# Statuses whose hydrated raw_transaction may also be dropped. 'decoded'
# keeps it for offline re-decode; see module docstring.
PRUNABLE_TRANSACTION_STATUSES = frozenset({
    "no_matching_instruction",
    "failed_transaction",
    "expired",
})

# SQL expression producing the stub for an existing raw_payload value.
# ``{column}`` is the qualified column reference (e.g. ``raw.raw_payload``).
# Idempotent: an already-pruned stub is returned unchanged so repeated
# terminal transitions never fingerprint the stub itself.
PRUNE_PAYLOAD_SQL = """CASE
  WHEN {column} ? '_pruned' THEN {column}
  ELSE jsonb_build_object(
    '_pruned', TRUE,
    'prune_reason', {reason},
    'original_bytes', pg_column_size({column}),
    'payload_md5', md5({column}::text)
  )
END"""


def payload_stub(payload: dict, reason: str) -> dict:
    """Return the stub stored instead of a terminal row's raw payload."""
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return {
        "_pruned": True,
        "prune_reason": reason,
        "original_bytes": len(canonical.encode("utf-8")),
        "payload_md5": hashlib.md5(canonical.encode("utf-8")).hexdigest(),
    }


# Admission classes whose pending rows store the light stub at insert.
# 'create' is deliberately absent (launch evidence keeps the full
# payload) and a missing/unrecognised admission fails closed to full.
PENDING_STUB_ADMISSIONS = frozenset({"trade", "unknown"})


def pending_payload_stub(admission: str) -> dict:
    """Light stub for a pending trade/unknown row (batch 18).

    No canonical JSON / MD5 / size: computing those per insert was
    measurable collector CPU, and nothing reads the payload back, so
    the audit value is the prune reason alone.
    """
    return {
        "_pruned": True,
        "prune_reason": f"pending_at_insert:admission={admission}",
    }


def stored_payload(payload: dict, decode_status: str | None,
                   admission: str | None = None) -> dict:
    """Payload to persist for a row inserted with ``decode_status``.

    Terminal-on-arrival rows (prefilter classification) store only the
    fingerprinted stub. Pending rows (``decode_status`` None or
    'pending') admitted as trade/unknown store the light stub; create
    admission, a missing/unrecognised admission, and every other
    status (transaction_unavailable, decode_error, unknown) fail
    closed by keeping the full payload.
    """
    if decode_status in PRUNABLE_PAYLOAD_STATUSES:
        return payload_stub(payload, f"terminal_at_insert:{decode_status}")
    if (decode_status is None or decode_status == "pending") \
            and admission in PENDING_STUB_ADMISSIONS:
        return pending_payload_stub(admission)
    return payload
