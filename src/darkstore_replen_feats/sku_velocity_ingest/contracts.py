"""Public data contracts and UTC time helpers for SKU velocity ingestion."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

VALID_TEMP_ZONES: frozenset[str] = frozenset({"chilled", "frozen", "ambient"})


def parse_utc_timestamp(value: str | datetime) -> datetime:
    """Parse an ISO-8601 timestamp string or datetime into UTC-aware datetime."""
    if isinstance(value, datetime):
        dt = value
    elif isinstance(value, str):
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("Timestamp string cannot be empty")
        if cleaned.endswith("Z"):
            cleaned = cleaned[:-1] + "+00:00"
        dt = datetime.fromisoformat(cleaned)
    else:
        raise TypeError(f"Unsupported timestamp type: {type(value).__name__}")
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


@dataclass(frozen=True)
class WindowBounds:
    """Half-open UTC aggregation interval [start, end)."""

    start_ts: datetime
    end_ts: datetime

    def __post_init__(self) -> None:
        if self.end_ts <= self.start_ts:
            raise ValueError(
                f"Invalid half-open window [{self.start_ts.isoformat()}, {self.end_ts.isoformat()})"
            )

    def contains(self, candidate: datetime) -> bool:
        """Return True iff candidate lies inside half-open [start_ts, end_ts)."""
        return self.start_ts <= candidate < self.end_ts


@dataclass(frozen=True)
class DarkstoreHeartbeat:
    """Darkstore telemetry heartbeat status snapshot."""

    darkstore_id: str
    city_region: str
    last_heartbeat_ts: datetime
    stream_status: str
    lag_seconds: float


@dataclass(frozen=True)
class ReplenTargetSpec:
    """Target darkstore-SKU pair requesting a replenishment feature row."""

    darkstore_id: str
    city_region: str
    sku_id: str
    sku_category: str
    temp_zone: str

    def entity_key(self) -> tuple[str, str]:
        """Return canonical (darkstore_id, sku_id) lookup key."""
        return (self.darkstore_id, self.sku_id)


@dataclass(frozen=True)
class SkuVelocityEvent:
    """Normalized darkstore SKU telemetry event before schema bridging."""

    event_id: str
    darkstore_id: str
    city_region: str
    sku_id: str
    sku_category: str
    temp_zone: str
    event_ts: datetime
    schema_version: str
    metrics: dict[str, float]


@dataclass(frozen=True)
class IngestBatchSummary:
    """Result of parsing, sanitizing, and slicing a darkstore event stream."""

    window: WindowBounds
    accepted_events: tuple[SkuVelocityEvent, ...]
    heartbeats: dict[str, DarkstoreHeartbeat]
    targets: tuple[ReplenTargetSpec, ...]
    dropped_outside_window: int = 0
    dropped_duplicate_ids: int = 0
    dropped_invalid_rows: int = 0
    is_empty_batch: bool = False
    ingest_warnings: tuple[str, ...] = field(default_factory=tuple)

    def to_diagnostics(self) -> dict[str, Any]:
        """Serialize ingestion telemetry into JSON-safe counters."""
        return {
            "accepted_count": len(self.accepted_events),
            "target_count": len(self.targets),
            "heartbeat_count": len(self.heartbeats),
            "dropped_outside_window": self.dropped_outside_window,
            "dropped_duplicate_ids": self.dropped_duplicate_ids,
            "dropped_invalid_rows": self.dropped_invalid_rows,
            "is_empty_batch": self.is_empty_batch,
            "ingest_warnings": list(self.ingest_warnings),
        }
