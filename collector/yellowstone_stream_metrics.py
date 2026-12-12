"""Windowed byte and throughput metrics for a Yellowstone transaction stream."""
from __future__ import annotations

import time
from dataclasses import dataclass, field


@dataclass
class YellowstoneStreamWindow:
    """Bounded in-memory stream counters; no transaction payloads or signatures retained."""

    interval_seconds: float = 60.0
    started_at: float = field(default_factory=time.monotonic)
    transactions_received: int = 0
    transactions_complete: int = 0
    transactions_incomplete: int = 0
    matched_transactions: int = 0
    protobuf_bytes: int = 0
    persisted_raw_rows: int = 0
    prefiltered_raw_rows: int = 0
    queue_accepted_raw_rows: int = 0

    def __post_init__(self) -> None:
        if self.interval_seconds <= 0:
            raise ValueError("yellowstone_metrics_interval_invalid")

    def record(
        self,
        *,
        protobuf_bytes: int,
        complete: bool,
        program_match_confirmed: bool,
        persisted_raw_rows: int,
        prefiltered_raw_rows: int,
        queue_accepted_raw_rows: int,
    ) -> None:
        values = (protobuf_bytes, persisted_raw_rows, prefiltered_raw_rows, queue_accepted_raw_rows)
        if any(isinstance(value, bool) or not isinstance(value, int) or value < 0 for value in values):
            raise ValueError("yellowstone_metrics_count_invalid")
        self.transactions_received += 1
        self.transactions_complete += int(complete)
        self.transactions_incomplete += int(not complete)
        self.matched_transactions += int(program_match_confirmed)
        self.protobuf_bytes += protobuf_bytes
        self.persisted_raw_rows += persisted_raw_rows
        self.prefiltered_raw_rows += prefiltered_raw_rows
        self.queue_accepted_raw_rows += queue_accepted_raw_rows

    def snapshot_if_due(
        self,
        *,
        queue_depth: int,
        queue_capacity: int,
        now: float | None = None,
    ) -> dict | None:
        if (isinstance(queue_depth, bool) or not isinstance(queue_depth, int)
                or isinstance(queue_capacity, bool) or not isinstance(queue_capacity, int)
                or queue_capacity < 0 or queue_depth < 0
                or (queue_capacity and queue_depth > queue_capacity)):
            raise ValueError("yellowstone_metrics_queue_invalid")
        current = time.monotonic() if now is None else now
        elapsed = current - self.started_at
        if elapsed < self.interval_seconds:
            return None
        minutes = elapsed / 60.0
        seconds_per_day = 86400.0
        snapshot = {
            "window_seconds": round(elapsed, 2),
            "transactions_received": self.transactions_received,
            "transactions_complete": self.transactions_complete,
            "transactions_incomplete": self.transactions_incomplete,
            "matched_transactions": self.matched_transactions,
            "protobuf_bytes": self.protobuf_bytes,
            "protobuf_bytes_per_transaction": round(
                self.protobuf_bytes / self.transactions_received, 1
            ) if self.transactions_received else 0,
            "estimated_stream_gib_per_day": round(
                self.protobuf_bytes / elapsed * seconds_per_day / (1024 ** 3), 4
            ) if elapsed > 0 else 0,
            "transactions_per_minute": round(self.transactions_received / minutes, 2)
                if minutes > 0 else 0,
            "persisted_raw_rows": self.persisted_raw_rows,
            "prefiltered_raw_rows": self.prefiltered_raw_rows,
            "queue_accepted_raw_rows": self.queue_accepted_raw_rows,
            "queue_depth": queue_depth,
            "queue_capacity": queue_capacity,
        }
        self.started_at = current
        self.transactions_received = 0
        self.transactions_complete = 0
        self.transactions_incomplete = 0
        self.matched_transactions = 0
        self.protobuf_bytes = 0
        self.persisted_raw_rows = 0
        self.prefiltered_raw_rows = 0
        self.queue_accepted_raw_rows = 0
        return snapshot
