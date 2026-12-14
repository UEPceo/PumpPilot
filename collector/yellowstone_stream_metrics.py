"""Windowed byte and throughput metrics for a Yellowstone transaction stream."""
from __future__ import annotations

import math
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
    receive_to_queue_ms: list[float] = field(default_factory=list)
    persist_ms: list[float] = field(default_factory=list)
    queue_dispatch_ms: list[float] = field(default_factory=list)
    queue_wait_ms: list[float] = field(default_factory=list)
    hydration_ms: list[float] = field(default_factory=list)
    decode_persist_ms: list[float] = field(default_factory=list)
    advisory_lock_wait_ms: list[float] = field(default_factory=list)
    slot_offset_samples: list[float] = field(default_factory=list)
    processed_to_confirmed_ms: list[float] = field(default_factory=list)
    max_latency_samples: int = 2048

    def __post_init__(self) -> None:
        if (isinstance(self.interval_seconds, bool) or not isinstance(self.interval_seconds, (int, float))
                or not math.isfinite(self.interval_seconds) or self.interval_seconds <= 0):
            raise ValueError("yellowstone_metrics_interval_invalid")
        if (isinstance(self.max_latency_samples, bool)
                or not isinstance(self.max_latency_samples, int)
                or self.max_latency_samples < 1):
            raise ValueError("yellowstone_metrics_sample_limit_invalid")

    def record(
        self,
        *,
        protobuf_bytes: int,
        complete: bool,
        program_match_confirmed: bool,
        persisted_raw_rows: int,
        prefiltered_raw_rows: int,
        queue_accepted_raw_rows: int,
        receive_to_queue_ms: float = 0.0,
        persist_ms: float = 0.0,
        queue_dispatch_ms: float = 0.0,
        slot_offset: int | None = None,
    ) -> None:
        values = (protobuf_bytes, persisted_raw_rows, prefiltered_raw_rows, queue_accepted_raw_rows)
        if any(isinstance(value, bool) or not isinstance(value, int) or value < 0 for value in values):
            raise ValueError("yellowstone_metrics_count_invalid")
        if (slot_offset is not None and (isinstance(slot_offset, bool)
                or not isinstance(slot_offset, int) or slot_offset < 0)):
            raise ValueError("yellowstone_metrics_slot_offset_invalid")
        latencies = (receive_to_queue_ms, persist_ms, queue_dispatch_ms)
        if any(isinstance(value, bool) or not isinstance(value, (int, float))
               or not math.isfinite(value) or value < 0 for value in latencies):
            raise ValueError("yellowstone_metrics_latency_invalid")
        self.transactions_received += 1
        self.transactions_complete += int(complete)
        self.transactions_incomplete += int(not complete)
        self.matched_transactions += int(program_match_confirmed)
        self.protobuf_bytes += protobuf_bytes
        self.persisted_raw_rows += persisted_raw_rows
        self.prefiltered_raw_rows += prefiltered_raw_rows
        for samples, value in zip(
            (self.receive_to_queue_ms, self.persist_ms, self.queue_dispatch_ms), latencies,
        ):
            samples.append(float(value))
            if len(samples) > self.max_latency_samples:
                del samples[:len(samples) - self.max_latency_samples]
        self.queue_accepted_raw_rows += queue_accepted_raw_rows
        if slot_offset is not None:
            self.slot_offset_samples.append(float(slot_offset))
            if len(self.slot_offset_samples) > self.max_latency_samples:
                del self.slot_offset_samples[:len(self.slot_offset_samples) - self.max_latency_samples]

    def record_pipeline(
        self, *, queue_wait_ms: float | None = None,
        hydration_ms: float | None = None, decode_persist_ms: float | None = None,
        advisory_lock_ms: float | None = None,
    ) -> None:
        values = (queue_wait_ms, hydration_ms, decode_persist_ms, advisory_lock_ms)
        targets = (self.queue_wait_ms, self.hydration_ms, self.decode_persist_ms, self.advisory_lock_wait_ms)
        for samples, value in zip(targets, values):
            if value is None:
                continue
            if (isinstance(value, bool) or not isinstance(value, (int, float))
                    or not math.isfinite(value) or value < 0):
                raise ValueError("yellowstone_metrics_pipeline_latency_invalid")
        for samples, value in zip(targets, values):
            if value is None:
                continue
            samples.append(float(value))
            if len(samples) > self.max_latency_samples:
                del samples[:len(samples) - self.max_latency_samples]

    def record_processed_lead(self, lead_ms: float) -> None:
        if isinstance(lead_ms, bool) or not isinstance(lead_ms, (int, float)) or not math.isfinite(lead_ms) or lead_ms < 0:
            raise ValueError("yellowstone_processed_lead_latency_invalid")
        self.processed_to_confirmed_ms.append(float(lead_ms))
        if len(self.processed_to_confirmed_ms) > self.max_latency_samples:
            del self.processed_to_confirmed_ms[:len(self.processed_to_confirmed_ms) - self.max_latency_samples]

    @staticmethod
    def _latency_summary(samples: list[float]) -> dict[str, float]:
        if not samples:
            return {"p50_ms": 0.0, "p95_ms": 0.0, "p99_ms": 0.0, "max_ms": 0.0}
        ordered = sorted(samples)
        p50 = ordered[max(0, math.ceil(len(ordered) * 0.50) - 1)]
        p95 = ordered[max(0, math.ceil(len(ordered) * 0.95) - 1)]
        p99 = ordered[max(0, math.ceil(len(ordered) * 0.99) - 1)]
        return {
            "p50_ms": round(p50, 3),
            "p95_ms": round(p95, 3),
            "p99_ms": round(p99, 3),
            "max_ms": round(ordered[-1], 3),
        }

    @staticmethod
    def _slot_offset_summary(samples: list[float]) -> dict[str, float]:
        summary = YellowstoneStreamWindow._latency_summary(samples)
        return {
            "p50_slots": summary["p50_ms"],
            "p95_slots": summary["p95_ms"],
            "p99_slots": summary["p99_ms"],
            "max_slots": summary["max_ms"],
        }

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
            "grpc_events_per_second": round(self.transactions_received / elapsed, 3)
                if elapsed > 0 else 0,
            "slot_offset": self._slot_offset_summary(self.slot_offset_samples),
            "slot_offset_sample_count": len(self.slot_offset_samples),
            "processed_to_confirmed_lead_latency": self._latency_summary(self.processed_to_confirmed_ms),
            "processed_signal_match_count": len(self.processed_to_confirmed_ms),
            "persisted_raw_rows": self.persisted_raw_rows,
            "prefiltered_raw_rows": self.prefiltered_raw_rows,
            "queue_accepted_raw_rows": self.queue_accepted_raw_rows,
            "queue_depth": queue_depth,
            "queue_capacity": queue_capacity,
            "receive_to_queue_latency": self._latency_summary(self.receive_to_queue_ms),
            "raw_persist_latency": self._latency_summary(self.persist_ms),
            "queue_dispatch_latency": self._latency_summary(self.queue_dispatch_ms),
            "queue_wait_latency": self._latency_summary(self.queue_wait_ms),
            "hydration_latency": self._latency_summary(self.hydration_ms),
            "decode_persist_latency": self._latency_summary(self.decode_persist_ms),
            "advisory_lock_wait_latency": self._latency_summary(self.advisory_lock_wait_ms),
            "latency_sample_count": len(self.receive_to_queue_ms),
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
        self.receive_to_queue_ms.clear()
        self.persist_ms.clear()
        self.queue_dispatch_ms.clear()
        self.queue_wait_ms.clear()
        self.hydration_ms.clear()
        self.decode_persist_ms.clear()
        self.advisory_lock_wait_ms.clear()
        self.slot_offset_samples.clear()
        self.processed_to_confirmed_ms.clear()
        return snapshot


# Shared by the Yellowstone receiver and its downstream decode workers.
YELLOWSTONE_STREAM_METRICS = YellowstoneStreamWindow()
