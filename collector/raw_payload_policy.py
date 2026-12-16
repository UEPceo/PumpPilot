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

- ``pending`` / ``transaction_unavailable`` rows keep the full payload. They
  may still be retried, and pruning them is never allowed here.
- ``decode_error`` rows keep everything: they are decoder-bug evidence for
  operator review and are never expired or deleted by retention either.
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

# Statuses whose raw_payload may be pruned to a stub. Deliberately excludes
# 'pending', 'transaction_unavailable' and 'decode_error'.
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


def stored_payload(payload: dict, decode_status: str | None) -> dict:
    """Payload to persist for a row inserted with ``decode_status``.

    Terminal-on-arrival rows (prefilter classification) store only the stub;
    anything still retryable stores the full payload. Unknown statuses fail
    closed by keeping the full payload.
    """
    if decode_status in PRUNABLE_PAYLOAD_STATUSES:
        return payload_stub(payload, f"terminal_at_insert:{decode_status}")
    return payload
